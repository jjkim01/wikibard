package com.tony.wikibard.adapter.outbound.jpa;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.model.PendingBurstTask;
import com.tony.wikibard.support.PostgresContainerConfiguration;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import({PostgresContainerConfiguration.class, BurstTaskOutboxJpaAdapter.class, BurstHistoryJpaAdapter.class,
		BurstTaskOutboxJpaAdapterIT.Metrics.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
@Tag("integration")
class BurstTaskOutboxJpaAdapterIT {

	private static final Instant T0 = Instant.parse("2026-11-14T00:00:00Z");

	@TestConfiguration(proxyBeanMethods = false)
	static class Metrics {

		@Bean
		MeterRegistry meterRegistry() {
			MeterRegistry registry = new SimpleMeterRegistry();
			WikibardMeters.register(registry, List.of());
			return registry;
		}

	}

	@Autowired
	private BurstTaskOutboxJpaAdapter adapter;

	@Autowired
	private BurstHistoryJpaAdapter history;

	@Autowired
	private BurstHistoryJpaRepository historyRepository;

	@Autowired
	private MeterRegistry registry;

	@Autowired
	private JdbcTemplate jdbc;

	@BeforeEach
	void clean() {
		jdbc.update("DELETE FROM burst_task_outbox");
		jdbc.update("DELETE FROM burst_history");
	}

	@Test
	void storesTheHistoryAndTheTaskTogether() {
		UUID id = UUID.randomUUID();

		boolean saved = adapter.saveDetected(detected(id, "Wikibard"), task("Wikibard", id));

		assertTrue(saved);
		assertEquals(List.of(detected(id, "Wikibard")), StoredHistories.recent(historyRepository, 10));
		List<PendingBurstTask> pending = adapter.findPending(10);
		assertEquals(1, pending.size());
		assertEquals(task("Wikibard", id), pending.get(0).task());
	}

	@Test
	void storesNeitherWhenTheHistoryRowCannotBeInserted() {
		UUID id = UUID.randomUUID();
		adapter.saveDetected(detected(id, "Wikibard"), task("Wikibard", id));
		clearOutbox();

		boolean saved = adapter.saveDetected(detected(id, "Wikibard"), task("Wikibard", id));

		assertFalse(saved);
		assertEquals(0, adapter.findPending(10).size());
		assertEquals(1, StoredHistories.recent(historyRepository, 10).size());
		assertEquals(1d, failures(WikibardMeters.RECORD_DETECTED));
		assertEquals(1d, registry.counter(WikibardMeters.SUMMARY_OUTCOME, WikibardMeters.TAG_RESULT, WikibardMeters.STATS_PUBLISH_FAILED).count());
	}

	@Test
	void storesATaskWithoutAnIdentifierAndLeavesTheHistoryAlone() {
		boolean saved = adapter.save(new BurstTask("enwiki", "Retry", 3L, null, 1_700_000_000_000L, null));

		assertTrue(saved);
		assertEquals(0, StoredHistories.recent(historyRepository, 10).size());
		BurstTask stored = adapter.findPending(10).get(0).task();
		assertNull(stored.burstId());
		assertNull(stored.stats());
		assertEquals("Retry", stored.title());
	}

	@Test
	void returnsPendingTasksInStorageOrderUpToTheLimit() {
		adapter.save(task("first", null));
		adapter.save(task("second", null));
		adapter.save(task("third", null));

		List<PendingBurstTask> pending = adapter.findPending(2);

		assertEquals(List.of("first", "second"), pending.stream().map(entry -> entry.task().title()).toList());
		assertTrue(pending.get(0).id() < pending.get(1).id());
	}

	@Test
	void removesAPublishedTaskAndIgnoresAMissingOne() {
		adapter.save(task("first", null));
		adapter.save(task("second", null));
		long firstId = adapter.findPending(10).get(0).id();

		adapter.removePublished(firstId);
		adapter.removePublished(firstId);

		assertEquals(List.of("second"), adapter.findPending(10).stream().map(entry -> entry.task().title()).toList());
	}

	private void clearOutbox() {
		jdbc.update("DELETE FROM burst_task_outbox");
	}

	private double failures(String operation) {
		return registry.get(WikibardMeters.HISTORY_WRITE_FAILURES).tag(WikibardMeters.TAG_OPERATION, operation).counter().count();
	}

	private static BurstHistory detected(UUID id, String title) {
		return BurstHistory.detected(id, "enwiki", title, 3L, 3L, 2L, T0);
	}

	private static BurstTask task(String title, UUID burstId) {
		return new BurstTask("enwiki", title, 3L, "stats", 1_700_000_000_000L, burstId);
	}

}
