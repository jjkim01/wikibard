package com.tony.wikibard.adapter.outbound.sse;

import com.tony.wikibard.adapter.shared.SoundscapeSseBroadcaster;
import com.tony.wikibard.core.model.BurstAlert;
import com.tony.wikibard.core.model.BurstLevel;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;

class SseBurstNotificationAdapterTest {

	private static final UUID ID = UUID.fromString("7b0e5f7e-5c1c-4a3e-9a47-2c2f0f7a1d11");

	private static final String STATS = "최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1";

	private final SoundscapeSseBroadcaster broadcaster = mock(SoundscapeSseBroadcaster.class);

	private final SseBurstNotificationAdapter adapter = new SseBurstNotificationAdapter(broadcaster);

	@Test
	void broadcastsTheBurstWithTheFullTitleAndLowerCaseLevel() {
		adapter.sendBurst(new BurstAlert(ID, "enwiki", "Tom, Dick and Harry", BurstLevel.GLOBAL, "메시지", STATS));

		verify(broadcaster).broadcastBurst(ID, "global", "Tom, Dick and Harry", "enwiki", "메시지", STATS);
	}

	@Test
	void omitsABlankStatsNote() {
		adapter.sendBurst(new BurstAlert(ID, "enwiki", "Wikibard", BurstLevel.LOCAL, "메시지", " "));

		verify(broadcaster).broadcastBurst(ID, "local", "Wikibard", "enwiki", "메시지", null);
	}

	@Test
	void ignoresABlankSummaryUpdate() {
		adapter.updateSummary("enwiki", "Wikibard", "  ", 10L);

		verify(broadcaster, never()).broadcastSummary(anyString(), anyString(), anyString(), anyLong());
	}

	@Test
	void forwardsTheStrippedSummaryWithTheElapsedTime() {
		adapter.updateSummary("enwiki", "Wikibard", " 원인\n전말 ", 1200L);

		verify(broadcaster).broadcastSummary("enwiki", "Wikibard", "원인\n전말", 1200L);
	}

}
