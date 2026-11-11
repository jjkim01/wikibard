package com.tony.pelton.core.service;

import com.tony.pelton.adapter.outbound.InMemoryWindowStateAdapter;
import com.tony.pelton.core.model.WikimediaChangeEvent;
import com.tony.pelton.core.port.out.NotificationPort;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WikimediaStreamServiceTest {

	private WikimediaStreamService service;

	private RecordingNotificationPort notifications;

	@BeforeEach
	void setUp() {
		notifications = new RecordingNotificationPort();
		service = new WikimediaStreamService(new InMemoryWindowStateAdapter(), notifications);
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
		for (int i = 0; i < 9; i++) {
			service.process(edit("enwiki", "Pelton", "editor", false, "edit-" + i));
		}

		assertTrue(notifications.messages.isEmpty());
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
		assertTrue(message.contains("참여 언어 2개"));
	}

	@Test
	void sendsBotAlertWhenOnlyBotsEdit() {
		service.process(edit("enwiki", "Pelton", "bot-a", true, "bot-1"));
		service.process(edit("enwiki", "Pelton", "bot-b", true, "bot-2"));
		service.process(edit("enwiki", "Pelton", "bot-a", true, "bot-3"));

		assertEquals(1, notifications.messages.size());
		assertTrue(notifications.messages.get(0).startsWith("[🤖 위키 봇 작업]"));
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

		@Override
		public void send(String message) {
			messages.add(message);
		}

	}

}
