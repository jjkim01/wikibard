package com.tony.wikibard.adapter.inbound.scheduler;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import com.tony.wikibard.core.model.OutboxRelayReport;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class BurstTaskRelaySchedulerTest {

	private final MeterRegistry registry = new SimpleMeterRegistry();

	BurstTaskRelaySchedulerTest() {
		WikibardMeters.register(registry, List.of());
	}

	@Test
	void countsThePublishedTasksWithoutAFailure() {
		BurstTaskRelayScheduler scheduler = new BurstTaskRelayScheduler(() -> new OutboxRelayReport(3, false), registry);

		scheduler.relay();

		assertEquals(3d, registry.counter(WikibardMeters.OUTBOX_RELAYED).count());
		assertEquals(0d, registry.counter(WikibardMeters.OUTBOX_RELAY_FAILURES).count());
	}

	@Test
	void countsAFailureAndTheTasksPublishedBeforeIt() {
		BurstTaskRelayScheduler scheduler = new BurstTaskRelayScheduler(() -> new OutboxRelayReport(1, true), registry);

		scheduler.relay();

		assertEquals(1d, registry.counter(WikibardMeters.OUTBOX_RELAYED).count());
		assertEquals(1d, registry.counter(WikibardMeters.OUTBOX_RELAY_FAILURES).count());
	}

	@Test
	void swallowsAnOutboxExceptionSoTheScheduleKeepsRunning() {
		BurstTaskRelayScheduler scheduler = new BurstTaskRelayScheduler(
				() -> {
					throw new IllegalStateException("db down");
				},
				registry);

		scheduler.relay();

		assertEquals(0d, registry.counter(WikibardMeters.OUTBOX_RELAYED).count());
		assertEquals(1d, registry.counter(WikibardMeters.OUTBOX_RELAY_FAILURES).count());
	}

}
