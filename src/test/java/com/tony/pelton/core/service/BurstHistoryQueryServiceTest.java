package com.tony.pelton.core.service;

import com.tony.pelton.core.model.BurstHistory;
import com.tony.pelton.core.model.SummaryOutcome;
import com.tony.pelton.core.port.out.BurstHistoryPort;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

class BurstHistoryQueryServiceTest {

	private final List<Integer> requestedLimits = new ArrayList<>();

	private final BurstHistoryQueryService service = new BurstHistoryQueryService(new BurstHistoryPort() {
		@Override
		public void recordDetected(BurstHistory history) {
		}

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
