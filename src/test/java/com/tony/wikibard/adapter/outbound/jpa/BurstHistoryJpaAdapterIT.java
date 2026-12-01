package com.tony.wikibard.adapter.outbound.jpa;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.SummaryOutcome;
import com.tony.wikibard.core.model.SummaryStatus;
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
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertFalse;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import({PostgresContainerConfiguration.class, BurstHistoryJpaAdapter.class, BurstHistoryJpaAdapterIT.Metrics.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
@Tag("integration")
class BurstHistoryJpaAdapterIT {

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
	private BurstHistoryJpaAdapter adapter;

	@Autowired
	private BurstHistoryJpaRepository repository;

	@Autowired
	private MeterRegistry registry;

	@Autowired
	private JdbcTemplate jdbc;

	@BeforeEach
	void clean() {
		jdbc.update("DELETE FROM burst_history");
	}

	@Test
	void countsEveryStartOfProcessing() {
		UUID id = UUID.randomUUID();
		seed(detected(id, "Wikibard", T0));

		adapter.recordProcessing(id);
		adapter.recordProcessing(id);

		BurstHistory stored = StoredHistories.recent(repository, 1).get(0);
		assertEquals(SummaryStatus.PROCESSING, stored.summaryStatus());
		assertEquals(2, stored.summaryAttempts());
	}

	@Test
	void completesTheSummaryWhenTheModelAnswered() {
		UUID id = UUID.randomUUID();
		seed(detected(id, "Wikibard", T0));
		Instant done = T0.plusSeconds(3);

		adapter.recordSummary(id, SummaryOutcome.AI, "원인\n전말", 1200L, done);

		BurstHistory stored = StoredHistories.recent(repository, 1).get(0);
		assertEquals(SummaryStatus.COMPLETED, stored.summaryStatus());
		assertEquals(SummaryOutcome.AI, stored.summaryOutcome());
		assertEquals("원인\n전말", stored.summary());
		assertEquals(1200L, stored.summaryElapsedMs());
		assertEquals(done, stored.summarizedAt());
	}

	@Test
	void recordsAFallbackAsTheFinalStatusWithItsReason() {
		UUID id = UUID.randomUUID();
		seed(detected(id, "Wikibard", T0));

		adapter.recordSummary(id, SummaryOutcome.STATS_EXHAUSTED, "최근 10분 3회", 0L, T0.plusSeconds(5));

		BurstHistory stored = StoredHistories.recent(repository, 1).get(0);
		assertEquals(SummaryStatus.FALLBACK, stored.summaryStatus());
		assertEquals(SummaryOutcome.STATS_EXHAUSTED, stored.summaryOutcome());
	}

	@Test
	void repeatingTheSameSummaryLeavesTheSameRow() {
		UUID id = UUID.randomUUID();
		seed(detected(id, "Wikibard", T0));

		adapter.recordSummary(id, SummaryOutcome.AI, "요약", 10L, T0.plusSeconds(1));
		BurstHistory first = StoredHistories.recent(repository, 1).get(0);
		adapter.recordSummary(id, SummaryOutcome.AI, "요약", 10L, T0.plusSeconds(1));

		assertEquals(first, StoredHistories.recent(repository, 1).get(0));
	}

	@Test
	void listsTheNewestFirstAndHonorsTheLimit() {
		seed(detected(UUID.randomUUID(), "Oldest", T0));
		seed(detected(UUID.randomUUID(), "Newest", T0.plus(2, ChronoUnit.MINUTES)));
		seed(detected(UUID.randomUUID(), "Middle", T0.plus(1, ChronoUnit.MINUTES)));

		List<String> titles = StoredHistories.recent(repository, 2).stream().map(BurstHistory::title).toList();

		assertEquals(List.of("Newest", "Middle"), titles);
	}

	@Test
	void doesNotFailWhenTheRowToUpdateIsMissing() {
		UUID missing = UUID.randomUUID();

		adapter.recordProcessing(missing);
		adapter.recordSummary(missing, SummaryOutcome.AI, "요약", 10L, T0);

		assertEquals(0, StoredHistories.recent(repository, 10).size());
		assertEquals(0d, failures(WikibardMeters.RECORD_PROCESSING));
		assertEquals(0d, failures(WikibardMeters.RECORD_SUMMARY));
	}

	@Test
	void claimsARetryOnlyOnceForAFailedSummary() {
		UUID id = UUID.randomUUID();
		seed(detected(id, "Wikibard", T0));
		adapter.recordProcessing(id);
		adapter.recordSummary(id, SummaryOutcome.STATS_EMPTY, null, 0L, T0.plusSeconds(1));

		assertTrue(adapter.claimRetry(id, 5));
		assertFalse(adapter.claimRetry(id, 5));

		BurstHistory stored = adapter.findById(id).orElseThrow();
		assertEquals(SummaryStatus.PENDING, stored.summaryStatus());
		assertEquals(1, stored.summaryAttempts());
	}

	@Test
	void doesNotClaimARetryForACompletedSummaryOrWhenAttemptsAreUsedUp() {
		UUID completed = UUID.randomUUID();
		seed(detected(completed, "Done", T0));
		adapter.recordSummary(completed, SummaryOutcome.AI, "요약", 10L, T0.plusSeconds(1));
		UUID exhausted = UUID.randomUUID();
		seed(detected(exhausted, "Exhausted", T0));
		for (int i = 0; i < 5; i++) {
			adapter.recordProcessing(exhausted);
		}
		adapter.recordSummary(exhausted, SummaryOutcome.STATS_EMPTY, null, 0L, T0.plusSeconds(1));

		assertFalse(adapter.claimRetry(completed, 5));
		assertFalse(adapter.claimRetry(exhausted, 5));
		assertFalse(adapter.claimRetry(UUID.randomUUID(), 5));
		assertTrue(adapter.findById(UUID.randomUUID()).isEmpty());
	}

	private void seed(BurstHistory history) {
		repository.save(BurstHistoryEntity.from(history));
	}

	private double failures(String operation) {
		return registry.get(WikibardMeters.HISTORY_WRITE_FAILURES).tag(WikibardMeters.TAG_OPERATION, operation).counter().count();
	}

	private static BurstHistory detected(UUID id, String title, Instant at) {
		return BurstHistory.detected(id, "enwiki", title, 3L, 3L, 2L, at);
	}

}
