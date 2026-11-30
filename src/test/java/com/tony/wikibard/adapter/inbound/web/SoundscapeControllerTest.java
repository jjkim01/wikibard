package com.tony.wikibard.adapter.inbound.web;

import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.support.RecordingBurstSummaryUseCase;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SoundscapeControllerTest {

	@Test
	void stampsTheRetryTaskWithTheInjectedClock() {
		RecordingBurstSummaryUseCase summaryUseCase = new RecordingBurstSummaryUseCase();
		List<BurstTask> published = summaryUseCase.enqueued();
		UUID burstId = UUID.randomUUID();
		Clock clock = Clock.fixed(Instant.parse("2026-11-14T00:00:00Z"), ZoneOffset.UTC);
		SoundscapeController controller = new SoundscapeController(
				null,
				summaryUseCase,
				clock);

		controller.retry(new SoundscapeController.BurstRetryRequest("enwiki", "Wikibard", 3L, "최근 10분 3회", burstId));

		assertEquals(1, published.size());
		assertEquals(clock.millis(), published.get(0).triggeredAt());
		assertEquals(burstId, published.get(0).burstId());
	}

}
