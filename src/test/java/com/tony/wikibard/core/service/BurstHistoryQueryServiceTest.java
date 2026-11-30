package com.tony.wikibard.core.service;

import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.SummaryOutcome;
import com.tony.wikibard.core.port.out.BurstHistoryPort;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

class BurstHistoryQueryServiceTest {

	private final List<Integer> requestedLimits = new ArrayList<>();

	private final BurstHistoryQueryService service = new BurstHistoryQueryService(new BurstHistoryPort() {
		@Override
		public void recordProcessing(UUID id) {
		}

		@Override
		public void recordSummary(UUID id, SummaryOutcome outcome, String summary, long elapsedMs, Instant summarizedAt) {
		}

		@Override
		public List<BurstHistory> findRecent(int limit) {
			requestedLimits.add(limit);
			return List.of();
		}

		@Override
		public Optional<BurstHistory> findById(UUID id) {
			return Optional.empty();
		}

		@Override
		public boolean claimRetry(UUID id, int attemptLimit) {
			return false;
		}
	});

	@Test
	void passesALimitInsideTheRangeThrough() {
		service.recent(30);

		assertEquals(List.of(30), requestedLimits);
	}

	@Test
	void capsATooLargeLimit() {
		service.recent(10_000);

		assertEquals(List.of(100), requestedLimits);
	}

	@Test
	void raisesANonPositiveLimitToOne() {
		service.recent(0);
		service.recent(-5);

		assertEquals(List.of(1, 1), requestedLimits);
	}

}
