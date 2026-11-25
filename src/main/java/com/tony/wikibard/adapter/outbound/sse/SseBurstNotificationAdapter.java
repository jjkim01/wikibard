package com.tony.wikibard.adapter.outbound.sse;

import com.tony.wikibard.adapter.shared.SoundscapeSseBroadcaster;
import com.tony.wikibard.core.model.BurstAlert;
import com.tony.wikibard.core.port.out.BurstNotificationPort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Locale;

@Component
public class SseBurstNotificationAdapter implements BurstNotificationPort {

	private static final Logger log = LoggerFactory.getLogger(SseBurstNotificationAdapter.class);

	private final SoundscapeSseBroadcaster soundscapeSseBroadcaster;

	public SseBurstNotificationAdapter(SoundscapeSseBroadcaster soundscapeSseBroadcaster) {
		this.soundscapeSseBroadcaster = soundscapeSseBroadcaster;
	}

	@Override
	public void sendBurst(BurstAlert alert) {
		log.info("[BURST] {}", alert.message());
		String stats = alert.stats() == null || alert.stats().isBlank() ? null : alert.stats().strip();
		soundscapeSseBroadcaster.broadcastBurst(
				alert.burstId(), alert.level().name().toLowerCase(Locale.ROOT), alert.title(), alert.wiki(), alert.message(), stats);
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

}
