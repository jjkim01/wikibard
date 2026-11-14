package com.tony.pelton.adapter.inbound.web;

import com.tony.pelton.core.model.BurstTask;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SoundscapeControllerTest {

	@Test
	void stampsTheRetryTaskWithTheInjectedClock() {
		List<BurstTask> published = new ArrayList<>();
		Clock clock = Clock.fixed(Instant.parse("2026-11-14T00:00:00Z"), ZoneOffset.UTC);
		SoundscapeController controller = new SoundscapeController(
				null,
				published::add,
				clock);

		controller.retry(new SoundscapeController.BurstRetryRequest("enwiki", "Pelton", 3L, "최근 5분 3회"));

		assertEquals(1, published.size());
		assertEquals(clock.millis(), published.get(0).triggeredAt());
	}

}
