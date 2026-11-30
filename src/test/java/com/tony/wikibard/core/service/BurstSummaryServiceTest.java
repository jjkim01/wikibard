package com.tony.wikibard.core.service;

import com.tony.wikibard.core.model.BurstAlert;
import com.tony.wikibard.core.model.BurstSummaryReport;
import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.model.SummaryStatus;
import com.tony.wikibard.core.model.RetryOutcome;
import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.SummaryOutcome;
import com.tony.wikibard.core.port.out.ArticleSummaryResult;
import com.tony.wikibard.core.port.out.BurstNotificationPort;
import com.tony.wikibard.core.port.out.SummaryUnavailableException;
import com.tony.wikibard.support.MutableClock;
import com.tony.wikibard.support.InMemoryBurstTaskOutboxAdapter;
import com.tony.wikibard.support.InMemoryRateLimitAdapter;
import com.tony.wikibard.support.RecordingBurstHistoryPort;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BurstSummaryServiceTest {

	private static final String STATS = "최근 10분 3회 · 사람 3 · 고유 편집자 2";

	private static final UUID ID = UUID.fromString("7b0e5f7e-5c1c-4a3e-9a47-2c2f0f7a1d11");

	private static final BurstTask TASK = new BurstTask("enwiki", "Wikibard", 3L, STATS, 1_700_000_000_000L, ID);

	private static final BurstTask UNTRACKED = new BurstTask("enwiki", "Wikibard", 3L, STATS, 1_700_000_000_000L, null);

	private final List<String> calls = new ArrayList<>();

	private final RecordingBurstHistoryPort history = new RecordingBurstHistoryPort();

	private final InMemoryBurstTaskOutboxAdapter outbox = new InMemoryBurstTaskOutboxAdapter();

	private final InMemoryRateLimitAdapter rateLimit = new InMemoryRateLimitAdapter();

	private final MutableClock clock = new MutableClock(Instant.parse("2026-11-14T00:00:00Z"));

	private final BurstNotificationPort notifications = new BurstNotificationPort() {
		@Override
		public void sendBurst(BurstAlert alert) {
		}

		@Override
		public void updateSummary(String wiki, String title, String summary, long elapsedMs) {
			calls.add("summary:" + summary + ":" + elapsedMs);
		}

		@Override
		public void updateStatus(String wiki, String title, String status) {
			calls.add("status:" + status);
		}
	};

	@Test
	void storesTheTaskInTheOutboxWithoutFallbackWhenTheSaveSucceeds() {
		BurstSummaryService service = new BurstSummaryService(
				(wiki, title, editCount) -> new ArticleSummaryResult("", 0L),
				notifications,
				outbox,
				history,
				rateLimit,
				clock);

		service.enqueue(TASK);

		assertEquals(List.of(TASK), outbox.tasks());
		assertTrue(calls.isEmpty());
		assertTrue(history.calls().isEmpty());
	}

	@Test
	void marksTheCardFailedAndShowsStatsWhenTheOutboxSaveFails() {
		outbox.rejectWrites();
		BurstSummaryService service = new BurstSummaryService(
				(wiki, title, editCount) -> new ArticleSummaryResult("", 0L),
				notifications,
				outbox,
				history,
				rateLimit,
				clock);

		service.enqueue(TASK);

		assertEquals(List.of("status:FAILED", "summary:" + STATS + ":0"), calls);
		assertEquals(List.of("summary:" + ID + ":STATS_PUBLISH_FAILED:null:0"), history.calls());
	}

	@Test
	void reportsAiAndUpdatesTheCardAndHistoryWithTheStrippedSummary() {
		BurstSummaryService service = service(new ArticleSummaryResult(" 원인\n전말 ", 1200L));

		BurstSummaryReport report = service.summarize(TASK);

		assertEquals(new BurstSummaryReport(SummaryOutcome.AI, 1200L), report);
		assertEquals(List.of("status:PROCESSING", "summary:원인\n전말:1200"), calls);
		assertEquals(List.of("processing:" + ID, "summary:" + ID + ":AI:원인\n전말:1200"), history.calls());
	}

	@Test
	void fallsBackToStatsWhenTheSummaryIsBlank() {
		BurstSummaryService service = service(new ArticleSummaryResult("  ", 30L));

		BurstSummaryReport report = service.summarize(TASK);

		assertEquals(new BurstSummaryReport(SummaryOutcome.STATS_EMPTY, 30L), report);
		assertEquals(List.of("status:PROCESSING", "summary:" + STATS + ":30"), calls);
		assertEquals(List.of("processing:" + ID, "summary:" + ID + ":STATS_EMPTY:null:30"), history.calls());
	}

	@Test
	void countsTheAttemptButLeavesTheResultOpenWhenTheSummaryIsUnavailable() {
		BurstSummaryService service = new BurstSummaryService(
				(wiki, title, editCount) -> {
					throw new SummaryUnavailableException(new IllegalStateException("timeout"));
				},
				notifications,
				outbox,
				history,
				rateLimit,
				clock);

		assertThrows(SummaryUnavailableException.class, () -> service.summarize(TASK));
		assertEquals(List.of("status:PROCESSING"), calls);
		assertEquals(List.of("processing:" + ID), history.calls());
	}

	@Test
	void givingUpShowsStatsAndRecordsTheReason() {
		BurstSummaryService service = service(new ArticleSummaryResult("", 0L));

		service.fallBackToStats(TASK, SummaryOutcome.STATS_EXHAUSTED);

		assertEquals(List.of("summary:" + STATS + ":0"), calls);
		assertEquals(List.of("summary:" + ID + ":STATS_EXHAUSTED:null:0"), history.calls());
	}

	@Test
	void skipsTheHistoryForATaskWithoutABurstId() {
		BurstSummaryService service = service(new ArticleSummaryResult("원인", 10L));

		service.summarize(UNTRACKED);
		service.fallBackToStats(UNTRACKED, SummaryOutcome.STATS_EXHAUSTED);

		assertTrue(history.calls().isEmpty());
		assertEquals(List.of("status:PROCESSING", "summary:원인:10", "summary:" + STATS + ":0"), calls);
	}

	private BurstSummaryService service(ArticleSummaryResult result) {
		return new BurstSummaryService(
				(wiki, title, editCount) -> result,
				notifications,
				outbox,
				history,
				rateLimit,
				clock);
	}


	@Test
	void retryRebuildsTheTaskFromTheStoredHistory() {
		history.store(failedHistory(1));
		BurstSummaryService service = service();

		assertEquals(RetryOutcome.QUEUED, service.retry(ID, "203.0.113.7"));

		assertEquals(1, outbox.tasks().size());
		BurstTask task = outbox.tasks().get(0);
		assertEquals("kowiki", task.wiki());
		assertEquals("서울", task.title());
		assertEquals(4L, task.editCount());
		assertEquals("최근 10분 4회 · 사람 3 · 고유 편집자 2", task.stats());
		assertEquals(clock.millis(), task.triggeredAt());
		assertEquals(ID, task.burstId());
		assertEquals(SummaryStatus.PENDING, history.stored(ID).orElseThrow().summaryStatus());
	}

	@Test
	void retryRefusesAnUnknownBurst() {
		assertEquals(RetryOutcome.NOT_FOUND, service().retry(ID, "203.0.113.7"));
		assertTrue(outbox.tasks().isEmpty());
	}

	@Test
	void retryRefusesABurstWhoseSummaryDidNotFail() {
		BurstHistory failed = failedHistory(1);
		history.store(new BurstHistory(ID, failed.wiki(), failed.title(), 4L, 3L, 2L, SummaryStatus.COMPLETED,
				SummaryOutcome.AI, "요약", 900L, 1, failed.detectedAt(), failed.detectedAt()));

		assertEquals(RetryOutcome.NOT_RETRYABLE, service().retry(ID, "203.0.113.7"));
		assertTrue(outbox.tasks().isEmpty());
	}

	@Test
	void retryStopsWhenTheAttemptsAreUsedUp() {
		history.store(failedHistory(BurstSummaryService.SUMMARY_ATTEMPT_LIMIT));

		assertEquals(RetryOutcome.NOT_RETRYABLE, service().retry(ID, "203.0.113.7"));
		assertTrue(outbox.tasks().isEmpty());
	}

	@Test
	void acceptsOnlyTheFirstOfRepeatedRetries() {
		history.store(failedHistory(1));
		BurstSummaryService service = service();

		assertEquals(RetryOutcome.QUEUED, service.retry(ID, "203.0.113.7"));
		assertEquals(RetryOutcome.NOT_RETRYABLE, service.retry(ID, "203.0.113.7"));
		assertEquals(RetryOutcome.NOT_RETRYABLE, service.retry(ID, "203.0.113.7"));

		assertEquals(1, outbox.tasks().size());
	}

	private BurstSummaryService service() {
		return new BurstSummaryService(
				(wiki, title, editCount) -> new ArticleSummaryResult("", 0L),
				notifications,
				outbox,
				history,
				rateLimit,
				clock);
	}

	private static BurstHistory failedHistory(int attempts) {
		Instant at = Instant.parse("2026-11-14T00:00:00Z");
		return new BurstHistory(ID, "kowiki", "서울", 4L, 3L, 2L, SummaryStatus.FALLBACK,
				SummaryOutcome.STATS_EMPTY, null, 0L, attempts, at, at);
	}


	@Test
	void refusesRetriesFromOneRequesterBeyondTheLimitWithoutTouchingHistory() {
		BurstSummaryService service = service();
		for (int i = 0; i < BurstSummaryService.RETRY_RATE_LIMIT; i++) {
			assertEquals(RetryOutcome.NOT_FOUND, service.retry(ID, "203.0.113.9"));
		}

		assertEquals(RetryOutcome.RATE_LIMITED, service.retry(ID, "203.0.113.9"));
		assertEquals(RetryOutcome.NOT_FOUND, service.retry(ID, "198.51.100.1"));
		assertTrue(history.calls().isEmpty());
	}

}
