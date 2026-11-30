package com.tony.wikibard.core.service;

import com.tony.wikibard.core.model.ArticleEdit;
import com.tony.wikibard.core.model.BurstAlert;
import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.BurstLevel;
import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.model.SummaryStatus;
import com.tony.wikibard.core.port.out.BurstNotificationPort;
import com.tony.wikibard.support.InMemoryBurstTaskOutboxAdapter;
import com.tony.wikibard.support.InMemoryCooldownAdapter;
import com.tony.wikibard.support.InMemoryWindowStateAdapter;
import com.tony.wikibard.support.MutableClock;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EditBurstDetectionServiceTest {

	private static final Instant START = Instant.parse("2026-11-14T00:00:00Z");

	private EditBurstDetectionService service;

	private RecordingBurstNotificationPort notifications;

	private MutableClock clock;

	private final List<ArticleEdit> broadcasts = new ArrayList<>();

	private final InMemoryBurstTaskOutboxAdapter outbox = new InMemoryBurstTaskOutboxAdapter();

	@BeforeEach
	void setUp() {
		notifications = new RecordingBurstNotificationPort();
		clock = new MutableClock(START);
		service = new EditBurstDetectionService(new InMemoryWindowStateAdapter(), new InMemoryCooldownAdapter(), notifications, outbox, broadcasts::add, clock);
	}

	@Test
	void broadcastsEveryProcessedEditToTheLiveView() {
		ArticleEdit first = edit("enwiki", "Wikibard", "editor-a", false, "edit-1");
		ArticleEdit second = edit("enwiki", "Wikibard", "editor-b", false, "edit-2");

		service.detect(first);
		service.detect(second);

		assertEquals(List.of(first, second), broadcasts);
	}

	@Test
	void tiesTheAlertAndTheSummaryTaskToTheSameBurstId() {
		EditBurstDetectionService identifying = new EditBurstDetectionService(
				new InMemoryWindowStateAdapter(), new InMemoryCooldownAdapter(), notifications, outbox,
				event -> {
				}, clock);

		identifying.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-1"));
		identifying.detect(edit("enwiki", "Wikibard", "editor-b", false, "en-2"));
		identifying.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-3"));

		assertNotNull(outbox.tasks().get(0).burstId());
		assertEquals(notifications.alerts.get(0).burstId(), outbox.tasks().get(0).burstId());
	}

	@Test
	void announcesTheBurstAndKeepsTheCardOnStatsWhenTheOutboxCannotStoreTheTask() {
		outbox.rejectWrites();

		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-1"));
		service.detect(edit("enwiki", "Wikibard", "editor-b", false, "en-2"));
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-3"));

		assertEquals(1, notifications.alerts.size());
		assertEquals(
				List.of("status:FAILED", "summary:" + notifications.alerts.get(0).stats() + ":0"),
				notifications.cardUpdates);
		assertTrue(outbox.tasks().isEmpty());
	}

	@Test
	void leavesTheCardAloneWhenTheOutboxStoresTheTask() {
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-1"));
		service.detect(edit("enwiki", "Wikibard", "editor-b", false, "en-2"));
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-3"));

		assertEquals(1, outbox.tasks().size());
		assertTrue(notifications.cardUpdates.isEmpty());
	}

	@Test
	void recordsADetectedBurstAsPendingBeforeItIsAnnounced() {
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-1"));
		service.detect(edit("enwiki", "Wikibard", "editor-b", true, "en-2"));
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-3"));

		assertEquals(1, outbox.detected().size());
		BurstHistory recorded = outbox.detected().get(0);
		assertEquals(notifications.alerts.get(0).burstId(), recorded.id());
		assertEquals("enwiki", recorded.wiki());
		assertEquals("Wikibard", recorded.title());
		assertEquals(BurstLevel.LOCAL, recorded.level());
		assertEquals(3L, recorded.editCount());
		assertEquals(2L, recorded.humanEditCount());
		assertEquals(2L, recorded.uniqueEditorCount());
		assertEquals(1L, recorded.activeWikiCount());
		assertEquals(SummaryStatus.PENDING, recorded.summaryStatus());
		assertEquals(0, recorded.summaryAttempts());
		assertEquals(START, recorded.detectedAt());
	}

	@Test
	void recordsNothingBelowTheThreshold() {
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-1"));
		service.detect(edit("enwiki", "Wikibard", "editor-b", false, "en-2"));

		assertTrue(outbox.detected().isEmpty());
	}

	@Test
	void recordsAGlobalBurstWithItsLanguageCount() {
		service.detect(edit("frwiki", "Wikibard", "editor-fr", false, "fr-1"));
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-1"));
		service.detect(edit("enwiki", "Wikibard", "editor-b", false, "en-2"));
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-3"));

		assertEquals(BurstLevel.GLOBAL, outbox.detected().get(0).level());
		assertEquals(2L, outbox.detected().get(0).activeWikiCount());
	}

	@Test
	void sendsOneAlertWhenTenEditsArriveWithinFiveMinutes() {
		for (int i = 0; i < 10; i++) {
			service.detect(edit("enwiki", "Wikibard", i < 5 ? "editor-a" : "editor-b", false, "edit-" + i));
		}

		assertEquals(1, notifications.messages.size());
	}

	@Test
	void doesNotAlertWhenSingleUserEditsTenTimes() {
		for (int i = 0; i < 10; i++) {
			service.detect(edit("enwiki", "Wikibard", "editor", false, "edit-" + i));
		}

		assertTrue(notifications.messages.isEmpty());
	}

	@Test
	void sendsOneAlertWhenTenEditsFromMultipleUsersArrive() {
		for (int i = 0; i < 10; i++) {
			service.detect(edit("enwiki", "Wikibard", i % 2 == 0 ? "editor-a" : "editor-b", false, "edit-" + i));
		}

		assertEquals(1, notifications.messages.size());
	}

	@Test
	void doesNotAlertBelowThreshold() {
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "below-1"));
		service.detect(edit("enwiki", "Wikibard", "editor-b", false, "below-2"));

		assertTrue(notifications.messages.isEmpty());
	}

	@Test
	void alertsExactlyWhenTheThirdEditArrives() {
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "arrive-1"));
		service.detect(edit("enwiki", "Wikibard", "editor-b", false, "arrive-2"));
		assertEquals(0, notifications.messages.size());

		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "arrive-3"));

		assertEquals(1, notifications.messages.size());
	}

	@Test
	void stillCountsAnEditExactlyFiveMinutesOld() {
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "exact-1"));
		service.detect(edit("enwiki", "Wikibard", "editor-b", false, "exact-2"));
		clock.advance(Duration.ofMinutes(5));

		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "exact-3"));

		assertEquals(1, notifications.messages.size());
	}

	@Test
	void dropsEditsOlderThanFiveMinutes() {
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "stale-1"));
		service.detect(edit("enwiki", "Wikibard", "editor-b", false, "stale-2"));
		clock.advance(Duration.ofMillis(300_001));

		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "stale-3"));

		assertTrue(notifications.messages.isEmpty());
	}

	@Test
	void suppressesRealertDuringCooldownAndRealertsAfterIt() {
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "cool-1"));
		service.detect(edit("enwiki", "Wikibard", "editor-b", false, "cool-2"));
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "cool-3"));
		assertEquals(1, notifications.messages.size());

		clock.advance(Duration.ofMinutes(4).plusSeconds(59));
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "cool-4"));
		service.detect(edit("enwiki", "Wikibard", "editor-b", false, "cool-5"));
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "cool-6"));
		assertEquals(1, notifications.messages.size());

		clock.advance(Duration.ofSeconds(1));
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "cool-7"));
		service.detect(edit("enwiki", "Wikibard", "editor-b", false, "cool-8"));
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "cool-9"));

		assertEquals(2, notifications.messages.size());
	}

	@Test
	void suppressesDuplicateAlertsDuringCooldown() {
		for (int i = 0; i < 15; i++) {
			service.detect(edit("enwiki", "Wikibard", i % 2 == 0 ? "editor-a" : "editor-b", false, "edit-" + i));
		}

		assertEquals(1, notifications.messages.size());
	}

	@Test
	void countsBotAndHumanEdits() {
		String url = "https://ko.wikipedia.org/wiki/손흥민";
		for (int i = 0; i < 2; i++) {
			service.detect(edit("kowiki", "손흥민", "편집봇", true, "bot-" + i));
		}
		for (int i = 0; i < 8; i++) {
			service.detect(edit("kowiki", "손흥민", "축구팬", false, "human-" + i, url));
		}

		assertEquals(1, notifications.messages.size());
		String message = notifications.messages.get(0);
		assertTrue(message.startsWith("[ℹ️ 위키 속보]"));
		assertTrue(message.contains("최근 5분 편집=3회 (사람 1회, 봇 2회, 고유 편집자 2명, 참여 언어 1개)"));
		assertTrue(message.contains("마지막 편집자=축구팬"));
		assertTrue(message.contains("링크=" + url));
	}

	@Test
	void sendsGlobalAlertWhenTheSameTitleBurstsAcrossWikis() {
		service.detect(edit("frwiki", "Wikibard", "editor-fr", false, "fr-1"));
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-1"));
		service.detect(edit("enwiki", "Wikibard", "editor-b", false, "en-2"));
		service.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-3"));

		assertEquals(1, notifications.messages.size());
		String message = notifications.messages.get(0);
		assertTrue(message.startsWith("[🚨 위키 글로벌 속보]"));
		assertEquals(BurstLevel.GLOBAL, notifications.alerts.get(0).level());
		assertTrue(message.contains("참여 언어 2개"));
	}

	@Test
	void publishesTheFiveMinuteEditCountWithTheStatsCard() {
		List<BurstTask> tasks = outbox.tasks();
		List<String> summaries = new ArrayList<>();
		BurstNotificationPort recording = new BurstNotificationPort() {
			@Override
			public void sendBurst(BurstAlert alert) {
				summaries.add(alert.stats());
			}

			@Override
			public void updateSummary(String wiki, String title, String summary, long elapsedMs) {
			}

			@Override
			public void updateStatus(String wiki, String title, String status) {
			}
		};
		EditBurstDetectionService summarizing = new EditBurstDetectionService(
				new InMemoryWindowStateAdapter(),
				new InMemoryCooldownAdapter(),
				recording,
				outbox,
				event -> {
				},
				Clock.systemUTC());

		summarizing.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-1"));
		summarizing.detect(edit("enwiki", "Wikibard", "editor-b", false, "en-2"));
		summarizing.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-3"));

		assertEquals(1, tasks.size());
		assertEquals("enwiki", tasks.get(0).wiki());
		assertEquals("Wikibard", tasks.get(0).title());
		assertEquals(3L, tasks.get(0).editCount());
		assertEquals("최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1", tasks.get(0).stats());
		assertEquals("최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1", summaries.get(0));
		assertTrue(tasks.get(0).triggeredAt() > 0L);
	}

	@Test
	void publishesABurstTaskWithoutUpdatingTheSummary() {
		List<BurstTask> tasks = outbox.tasks();
		List<String> immediate = new ArrayList<>();
		List<String> updates = new ArrayList<>();
		BurstNotificationPort recording = new BurstNotificationPort() {
			@Override
			public void sendBurst(BurstAlert alert) {
				immediate.add(alert.stats());
			}

			@Override
			public void updateSummary(String wiki, String title, String summary, long elapsedMs) {
				updates.add(summary);
			}

			@Override
			public void updateStatus(String wiki, String title, String status) {
			}
		};
		EditBurstDetectionService summarizing = new EditBurstDetectionService(
				new InMemoryWindowStateAdapter(),
				new InMemoryCooldownAdapter(),
				recording,
				outbox,
				event -> {
				},
				Clock.systemUTC());

		summarizing.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-1"));
		summarizing.detect(edit("enwiki", "Wikibard", "editor-b", false, "en-2"));
		summarizing.detect(edit("enwiki", "Wikibard", "editor-a", false, "en-3"));

		assertEquals("최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1", immediate.get(0));
		assertEquals(1, tasks.size());
		assertTrue(updates.isEmpty());
	}

	@Test
	void doesNotAlertWhenOnlyBotsEdit() {
		service.detect(edit("enwiki", "Wikibard", "bot-a", true, "bot-1"));
		service.detect(edit("enwiki", "Wikibard", "bot-b", true, "bot-2"));
		service.detect(edit("enwiki", "Wikibard", "bot-a", true, "bot-3"));

		assertTrue(notifications.messages.isEmpty());
	}

	private static ArticleEdit edit(String wiki, String title, String user, boolean bot, String eventId) {
		return edit(wiki, title, user, bot, eventId, "https://example.org/wiki/" + title);
	}

	private static ArticleEdit edit(
			String wiki,
			String title,
			String user,
			boolean bot,
			String eventId,
			String url) {
		return new ArticleEdit(
				eventId,
				wiki,
				title,
				user,
				bot,
				Instant.now(),
				"요약",
				0,
				"edit",
				url,
				null);
	}

	private static final class RecordingBurstNotificationPort implements BurstNotificationPort {

		private final List<String> messages = new ArrayList<>();

		private final List<BurstAlert> alerts = new ArrayList<>();

		private final List<String> cardUpdates = new ArrayList<>();

		@Override
		public void sendBurst(BurstAlert alert) {
			messages.add(alert.message());
			alerts.add(alert);
		}

		@Override
		public void updateSummary(String wiki, String title, String summary, long elapsedMs) {
			cardUpdates.add("summary:" + summary + ":" + elapsedMs);
		}

		@Override
		public void updateStatus(String wiki, String title, String status) {
			cardUpdates.add("status:" + status);
		}

	}

}
