package com.tony.wikibard.adapter.outbound.jpa;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.BurstLevel;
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

		BurstHistory stored = adapter.findRecent(1).get(0);
		assertEquals(SummaryStatus.PROCESSING, stored.summaryStatus());
		assertEquals(2, stored.summaryAttempts());
	}

	@Test
	void completesTheSummaryWhenTheModelAnswered() {
		UUID id = UUID.randomUUID();
		seed(detected(id, "Wikibard", T0));
		Instant done = T0.plusSeconds(3);

		adapter.recordSummary(id, SummaryOutcome.AI, "원인\n전말", 1200L, done);

		BurstHistory stored = adapter.findRecent(1).get(0);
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

		adapter.recordSummary(id, SummaryOutcome.STATS_EXHAUSTED, "최근 5분 3회", 0L, T0.plusSeconds(5));

		BurstHistory stored = adapter.findRecent(1).get(0);
		assertEquals(SummaryStatus.FALLBACK, stored.summaryStatus());
		assertEquals(SummaryOutcome.STATS_EXHAUSTED, stored.summaryOutcome());
	}

	@Test
	void repeatingTheSameSummaryLeavesTheSameRow() {
		UUID id = UUID.randomUUID();
		seed(detected(id, "Wikibard", T0));

		adapter.recordSummary(id, SummaryOutcome.AI, "요약", 10L, T0.plusSeconds(1));
		BurstHistory first = adapter.findRecent(1).get(0);
		adapter.recordSummary(id, SummaryOutcome.AI, "요약", 10L, T0.plusSeconds(1));

		assertEquals(first, adapter.findRecent(1).get(0));
	}

	@Test
	void listsTheNewestFirstAndHonorsTheLimit() {
		seed(detected(UUID.randomUUID(), "Oldest", T0));
		seed(detected(UUID.randomUUID(), "Newest", T0.plus(2, ChronoUnit.MINUTES)));
		seed(detected(UUID.randomUUID(), "Middle", T0.plus(1, ChronoUnit.MINUTES)));

		List<String> titles = adapter.findRecent(2).stream().map(BurstHistory::title).toList();

		assertEquals(List.of("Newest", "Middle"), titles);
	}

	@Test
	void doesNotFailWhenTheRowToUpdateIsMissing() {
		UUID missing = UUID.randomUUID();

		adapter.recordProcessing(missing);
		adapter.recordSummary(missing, SummaryOutcome.AI, "요약", 10L, T0);

		assertEquals(0, adapter.findRecent(10).size());
		assertEquals(0d, failures(WikibardMeters.RECORD_PROCESSING));
		assertEquals(0d, failures(WikibardMeters.RECORD_SUMMARY));
	}

	private void seed(BurstHistory history) {
		repository.save(BurstHistoryEntity.from(history));
	}

	private double failures(String operation) {
		return registry.get(WikibardMeters.HISTORY_WRITE_FAILURES).tag(WikibardMeters.TAG_OPERATION, operation).counter().count();
	}

	private static BurstHistory detected(UUID id, String title, Instant at) {
		return BurstHistory.detected(id, "enwiki", title, BurstLevel.LOCAL, 3L, 3L, 2L, 1L, at);
	}

}
