package com.tony.pelton.core.service;

import com.tony.pelton.core.model.BurstAlert;
import com.tony.pelton.core.model.BurstSummaryReport;
import com.tony.pelton.core.model.BurstTask;
import com.tony.pelton.core.model.SummaryOutcome;
import com.tony.pelton.core.port.out.ArticleSummaryResult;
import com.tony.pelton.core.port.out.BurstNotificationPort;
import com.tony.pelton.core.port.out.SummaryUnavailableException;
import com.tony.pelton.support.MutableClock;
import com.tony.pelton.support.RecordingBurstHistoryPort;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BurstSummaryServiceTest {

	private static final String STATS = "최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1";

	private static final UUID ID = UUID.fromString("7b0e5f7e-5c1c-4a3e-9a47-2c2f0f7a1d11");

	private static final BurstTask TASK = new BurstTask("enwiki", "Pelton", 3L, STATS, 1_700_000_000_000L, ID);

	private static final BurstTask UNTRACKED = new BurstTask("enwiki", "Pelton", 3L, STATS, 1_700_000_000_000L, null);

	private final List<String> calls = new ArrayList<>();

	private final RecordingBurstHistoryPort history = new RecordingBurstHistoryPort();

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
	void publishesTheTaskWithoutFallbackWhenTheQueueAccepts() {
		List<BurstTask> published = new ArrayList<>();
		BurstSummaryService service = new BurstSummaryService(
				(wiki, title, editCount) -> new ArticleSummaryResult("", 0L),
				notifications,
				task -> {
					published.add(task);
					return CompletableFuture.completedFuture(null);
				},
				history,
				clock);

		service.enqueue(TASK);

		assertEquals(List.of(TASK), published);
		assertTrue(calls.isEmpty());
		assertTrue(history.calls().isEmpty());
	}

	@Test
	void marksTheCardFailedAndShowsStatsWhenThePublishFails() {
		BurstSummaryService service = new BurstSummaryService(
				(wiki, title, editCount) -> new ArticleSummaryResult("", 0L),
				notifications,
				task -> CompletableFuture.failedFuture(new IllegalStateException("broker")),
				history,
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
				task -> CompletableFuture.completedFuture(null),
				history,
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
				task -> CompletableFuture.completedFuture(null),
				history,
				clock);
	}

}
