package com.tony.pelton.adapter.outbound;

import com.tony.pelton.adapter.outbound.sse.SoundscapeSseBroadcaster;
import com.tony.pelton.core.port.out.NotificationPort;
import org.springframework.stereotype.Component;

@Component
public class ConsoleNotificationAdapter implements NotificationPort {

	private static final String GLOBAL_PREFIX = "[🚨 위키 글로벌 속보]";

	private static final String LOCAL_PREFIX = "[ℹ️ 위키 속보]";

	private final SoundscapeSseBroadcaster soundscapeSseBroadcaster;

	public ConsoleNotificationAdapter(SoundscapeSseBroadcaster soundscapeSseBroadcaster) {
		this.soundscapeSseBroadcaster = soundscapeSseBroadcaster;
	}

	@Override
	public void send(String message) {
		send(message, null);
	}

	@Override
	public void send(String message, String summary) {
		System.out.println(message);
		String level = levelOf(message);
		if (level == null) {
			return;
		}
		String note = summary == null || summary.isBlank() ? null : summary.strip();
		soundscapeSseBroadcaster.broadcastBurst(level, field(message, "문서="), field(message, "위키="), message, note);
	}

	@Override
	public void updateSummary(String wiki, String title, String summary) {
		updateSummary(wiki, title, summary, 0L);
	}

	@Override
	public void updateSummary(String wiki, String title, String summary, long elapsedMs) {
		if (summary == null || summary.isBlank()) {
			return;
		}
		soundscapeSseBroadcaster.broadcastSummary(wiki, title, summary.strip(), elapsedMs);
	}

	@Override
	public void updateStatus(String wiki, String title, String status) {
		soundscapeSseBroadcaster.broadcastStatus(wiki, title, status);
	}

	private static String levelOf(String message) {
		if (message == null) {
			return null;
		}
		if (message.startsWith(GLOBAL_PREFIX)) {
			return "global";
		}
		if (message.startsWith(LOCAL_PREFIX)) {
			return "local";
		}
		return null;
	}

	private static String field(String message, String key) {
		int start = message.indexOf(key);
		if (start < 0) {
			return "";
		}
		start += key.length();
		int end = message.indexOf(',', start);
		if (end < 0) {
			return message.substring(start);
		}
		return message.substring(start, end);
	}

}
