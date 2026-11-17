package com.tony.pelton.core.service;

import com.tony.pelton.core.model.BurstAlert;
import com.tony.pelton.core.model.BurstHistory;
import com.tony.pelton.core.model.BurstLevel;
import com.tony.pelton.core.model.BurstTask;
import com.tony.pelton.core.model.SummaryStatus;
import com.tony.pelton.core.model.WikimediaChangeEvent;
import com.tony.pelton.core.port.out.NotificationPort;
import com.tony.pelton.support.InMemoryCooldownAdapter;
import com.tony.pelton.support.InMemoryWindowStateAdapter;
import com.tony.pelton.support.MutableClock;
import com.tony.pelton.support.RecordingBurstHistoryPort;
import com.tony.pelton.support.RecordingBurstSummaryUseCase;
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

class WikimediaStreamServiceTest {

	private static final Instant START = Instant.parse("2026-11-14T00:00:00Z");

	private WikimediaStreamService service;

	private RecordingNotificationPort notifications;

	private MutableClock clock;

	private final List<WikimediaChangeEvent> broadcasts = new ArrayList<>();

	private final RecordingBurstHistoryPort history = new RecordingBurstHistoryPort();

	@BeforeEach
	void setUp() {
		notifications = new RecordingNotificationPort();
		clock = new MutableClock(START);
		service = new WikimediaStreamService(new InMemoryWindowStateAdapter(), new InMemoryCooldownAdapter(), notifications, history, new RecordingBurstSummaryUseCase(), broadcasts::add, clock);
	}

	@Test
	void broadcastsEveryProcessedEditToTheLiveView() {
		WikimediaChangeEvent first = edit("enwiki", "Pelton", "editor-a", false, "edit-1");
		WikimediaChangeEvent second = edit("enwiki", "Pelton", "editor-b", false, "edit-2");

		service.process(first);
		service.process(second);

		assertEquals(List.of(first, second), broadcasts);
	}

	@Test
	void tiesTheAlertAndTheSummaryTaskToTheSameBurstId() {
		RecordingBurstSummaryUseCase summaryUseCase = new RecordingBurstSummaryUseCase();
		WikimediaStreamService identifying = new WikimediaStreamService(
				new InMemoryWindowStateAdapter(), new InMemoryCooldownAdapter(), notifications, history, summaryUseCase,
				event -> {
				}, clock);

		identifying.process(edit("enwiki", "Pelton", "editor-a", false, "en-1"));
		identifying.process(edit("enwiki", "Pelton", "editor-b", false, "en-2"));
		identifying.process(edit("enwiki", "Pelton", "editor-a", false, "en-3"));

		assertNotNull(summaryUseCase.enqueued().get(0).burstId());
		assertEquals(notifications.alerts.get(0).burstId(), summaryUseCase.enqueued().get(0).burstId());
	}

	@Test
	void recordsADetectedBurstAsPendingBeforeItIsAnnounced() {
		service.process(edit("enwiki", "Pelton", "editor-a", false, "en-1"));
		service.process(edit("enwiki", "Pelton", "editor-b", true, "en-2"));
		service.process(edit("enwiki", "Pelton", "editor-a", false, "en-3"));

		assertEquals(1, history.detected().size());
		BurstHistory recorded = history.detected().get(0);
		assertEquals(notifications.alerts.get(0).burstId(), recorded.id());
		assertEquals("enwiki", recorded.wiki());
		assertEquals("Pelton", recorded.title());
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
		service.process(edit("enwiki", "Pelton", "editor-a", false, "en-1"));
		service.process(edit("enwiki", "Pelton", "editor-b", false, "en-2"));

		assertTrue(history.detected().isEmpty());
	}

	@Test
	void recordsAGlobalBurstWithItsLanguageCount() {
		service.process(edit("frwiki", "Pelton", "editor-fr", false, "fr-1"));
		service.process(edit("enwiki", "Pelton", "editor-a", false, "en-1"));
		service.process(edit("enwiki", "Pelton", "editor-b", false, "en-2"));
		service.process(edit("enwiki", "Pelton", "editor-a", false, "en-3"));

		assertEquals(BurstLevel.GLOBAL, history.detected().get(0).level());
		assertEquals(2L, history.detected().get(0).activeWikiCount());
	}

	@Test
	void sendsOneAlertWhenTenEditsArriveWithinFiveMinutes() {
		for (int i = 0; i < 10; i++) {
			service.process(edit("enwiki", "Pelton", i < 5 ? "editor-a" : "editor-b", false, "edit-" + i));
		}

		assertEquals(1, notifications.messages.size());
	}

	@Test
	void doesNotAlertWhenSingleUserEditsTenTimes() {
		for (int i = 0; i < 10; i++) {
			service.process(edit("enwiki", "Pelton", "editor", false, "edit-" + i));
		}

		assertTrue(notifications.messages.isEmpty());
	}

	@Test
	void sendsOneAlertWhenTenEditsFromMultipleUsersArrive() {
		for (int i = 0; i < 10; i++) {
			service.process(edit("enwiki", "Pelton", i % 2 == 0 ? "editor-a" : "editor-b", false, "edit-" + i));
		}

		assertEquals(1, notifications.messages.size());
	}

	@Test
	void doesNotAlertBelowThreshold() {
		service.process(edit("enwiki", "Pelton", "editor-a", false, "below-1"));
		service.process(edit("enwiki", "Pelton", "editor-b", false, "below-2"));

		assertTrue(notifications.messages.isEmpty());
	}

	@Test
	void alertsExactlyWhenTheThirdEditArrives() {
		service.process(edit("enwiki", "Pelton", "editor-a", false, "arrive-1"));
		service.process(edit("enwiki", "Pelton", "editor-b", false, "arrive-2"));
		assertEquals(0, notifications.messages.size());

		service.process(edit("enwiki", "Pelton", "editor-a", false, "arrive-3"));

		assertEquals(1, notifications.messages.size());
	}

	@Test
	void stillCountsAnEditExactlyFiveMinutesOld() {
		service.process(edit("enwiki", "Pelton", "editor-a", false, "exact-1"));
		service.process(edit("enwiki", "Pelton", "editor-b", false, "exact-2"));
		clock.advance(Duration.ofMinutes(5));

		service.process(edit("enwiki", "Pelton", "editor-a", false, "exact-3"));

		assertEquals(1, notifications.messages.size());
	}

	@Test
	void dropsEditsOlderThanFiveMinutes() {
		service.process(edit("enwiki", "Pelton", "editor-a", false, "stale-1"));
		service.process(edit("enwiki", "Pelton", "editor-b", false, "stale-2"));
		clock.advance(Duration.ofMillis(300_001));

		service.process(edit("enwiki", "Pelton", "editor-a", false, "stale-3"));

		assertTrue(notifications.messages.isEmpty());
	}

	@Test
	void suppressesRealertDuringCooldownAndRealertsAfterIt() {
		service.process(edit("enwiki", "Pelton", "editor-a", false, "cool-1"));
		service.process(edit("enwiki", "Pelton", "editor-b", false, "cool-2"));
		service.process(edit("enwiki", "Pelton", "editor-a", false, "cool-3"));
		assertEquals(1, notifications.messages.size());

		clock.advance(Duration.ofMinutes(4).plusSeconds(59));
		service.process(edit("enwiki", "Pelton", "editor-a", false, "cool-4"));
		service.process(edit("enwiki", "Pelton", "editor-b", false, "cool-5"));
		service.process(edit("enwiki", "Pelton", "editor-a", false, "cool-6"));
		assertEquals(1, notifications.messages.size());

		clock.advance(Duration.ofSeconds(1));
		service.process(edit("enwiki", "Pelton", "editor-a", false, "cool-7"));
		service.process(edit("enwiki", "Pelton", "editor-b", false, "cool-8"));
		service.process(edit("enwiki", "Pelton", "editor-a", false, "cool-9"));

		assertEquals(2, notifications.messages.size());
	}

	@Test
	void suppressesDuplicateAlertsDuringCooldown() {
		for (int i = 0; i < 15; i++) {
			service.process(edit("enwiki", "Pelton", i % 2 == 0 ? "editor-a" : "editor-b", false, "edit-" + i));
		}

		assertEquals(1, notifications.messages.size());
	}

	@Test
	void countsBotAndHumanEdits() {
		String url = "https://ko.wikipedia.org/wiki/손흥민";
		for (int i = 0; i < 2; i++) {
			service.process(edit("kowiki", "손흥민", "편집봇", true, "bot-" + i));
		}
		for (int i = 0; i < 8; i++) {
			service.process(edit("kowiki", "손흥민", "축구팬", false, "human-" + i, url));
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
		service.process(edit("frwiki", "Pelton", "editor-fr", false, "fr-1"));
		service.process(edit("enwiki", "Pelton", "editor-a", false, "en-1"));
		service.process(edit("enwiki", "Pelton", "editor-b", false, "en-2"));
		service.process(edit("enwiki", "Pelton", "editor-a", false, "en-3"));

		assertEquals(1, notifications.messages.size());
		String message = notifications.messages.get(0);
		assertTrue(message.startsWith("[🚨 위키 글로벌 속보]"));
		assertEquals(BurstLevel.GLOBAL, notifications.alerts.get(0).level());
		assertTrue(message.contains("참여 언어 2개"));
	}

	@Test
	void publishesTheFiveMinuteEditCountWithTheStatsCard() {
		RecordingBurstSummaryUseCase summaryUseCase = new RecordingBurstSummaryUseCase();
		List<BurstTask> tasks = summaryUseCase.enqueued();
		List<String> summaries = new ArrayList<>();
		NotificationPort recording = new NotificationPort() {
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
		WikimediaStreamService summarizing = new WikimediaStreamService(
				new InMemoryWindowStateAdapter(),
				new InMemoryCooldownAdapter(),
				recording,
				history,
				summaryUseCase,
				event -> {
				},
				Clock.systemUTC());

		summarizing.process(edit("enwiki", "Pelton", "editor-a", false, "en-1"));
		summarizing.process(edit("enwiki", "Pelton", "editor-b", false, "en-2"));
		summarizing.process(edit("enwiki", "Pelton", "editor-a", false, "en-3"));

		assertEquals(1, tasks.size());
		assertEquals("enwiki", tasks.get(0).wiki());
		assertEquals("Pelton", tasks.get(0).title());
		assertEquals(3L, tasks.get(0).editCount());
		assertEquals("최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1", tasks.get(0).stats());
		assertEquals("최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1", summaries.get(0));
		assertTrue(tasks.get(0).triggeredAt() > 0L);
	}

	@Test
	void publishesABurstTaskWithoutUpdatingTheSummary() {
		RecordingBurstSummaryUseCase summaryUseCase = new RecordingBurstSummaryUseCase();
		List<BurstTask> tasks = summaryUseCase.enqueued();
		List<String> immediate = new ArrayList<>();
		List<String> updates = new ArrayList<>();
		NotificationPort recording = new NotificationPort() {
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
		WikimediaStreamService summarizing = new WikimediaStreamService(
				new InMemoryWindowStateAdapter(),
				new InMemoryCooldownAdapter(),
				recording,
				history,
				summaryUseCase,
				event -> {
				},
				Clock.systemUTC());

		summarizing.process(edit("enwiki", "Pelton", "editor-a", false, "en-1"));
		summarizing.process(edit("enwiki", "Pelton", "editor-b", false, "en-2"));
		summarizing.process(edit("enwiki", "Pelton", "editor-a", false, "en-3"));

		assertEquals("최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1", immediate.get(0));
		assertEquals(1, tasks.size());
		assertTrue(updates.isEmpty());
	}

	@Test
	void doesNotAlertWhenOnlyBotsEdit() {
		service.process(edit("enwiki", "Pelton", "bot-a", true, "bot-1"));
		service.process(edit("enwiki", "Pelton", "bot-b", true, "bot-2"));
		service.process(edit("enwiki", "Pelton", "bot-a", true, "bot-3"));

		assertTrue(notifications.messages.isEmpty());
	}

	private static WikimediaChangeEvent edit(String wiki, String title, String user, boolean bot, String eventId) {
		return edit(wiki, title, user, bot, eventId, "https://example.org/wiki/" + title);
	}

	private static WikimediaChangeEvent edit(
			String wiki,
			String title,
			String user,
			boolean bot,
			String eventId,
			String url) {
		return new WikimediaChangeEvent(
				eventId,
				wiki,
				title,
				user,
				bot,
				Instant.now(),
				"요약",
				0,
				"edit",
				url);
	}

	private static final class RecordingNotificationPort implements NotificationPort {

		private final List<String> messages = new ArrayList<>();

		private final List<BurstAlert> alerts = new ArrayList<>();

		@Override
		public void sendBurst(BurstAlert alert) {
			messages.add(alert.message());
			alerts.add(alert);
		}

		@Override
		public void updateSummary(String wiki, String title, String summary, long elapsedMs) {
		}

		@Override
		public void updateStatus(String wiki, String title, String status) {
		}

	}

}
