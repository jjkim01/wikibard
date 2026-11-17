package com.tony.pelton.core.service;

import com.tony.pelton.core.model.BurstAlert;
import com.tony.pelton.core.model.BurstSummaryReport;
import com.tony.pelton.core.model.BurstTask;
import com.tony.pelton.core.model.SummaryOutcome;
import com.tony.pelton.core.port.out.ArticleSummaryResult;
import com.tony.pelton.core.port.out.NotificationPort;
import com.tony.pelton.core.port.out.SummaryUnavailableException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BurstSummaryServiceTest {

	private static final String STATS = "최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1";

	private static final BurstTask TASK = new BurstTask("enwiki", "Pelton", 3L, STATS, 1_700_000_000_000L, null);

	private final List<String> calls = new ArrayList<>();

	private final NotificationPort notifications = new NotificationPort() {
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
				});

		service.enqueue(TASK);

		assertEquals(List.of(TASK), published);
		assertTrue(calls.isEmpty());
	}

	@Test
	void marksTheCardFailedAndShowsStatsWhenThePublishFails() {
		BurstSummaryService service = new BurstSummaryService(
				(wiki, title, editCount) -> new ArticleSummaryResult("", 0L),
				notifications,
				task -> CompletableFuture.failedFuture(new IllegalStateException("broker")));

		service.enqueue(TASK);

		assertEquals(List.of("status:FAILED", "summary:" + STATS + ":0"), calls);
	}

	@Test
	void reportsAiAndUpdatesTheCardWithTheStrippedSummary() {
		BurstSummaryService service = service(new ArticleSummaryResult(" 원인\n전말 ", 1200L));

		BurstSummaryReport report = service.summarize(TASK);

		assertEquals(new BurstSummaryReport(SummaryOutcome.AI, 1200L), report);
		assertEquals(List.of("status:PROCESSING", "summary:원인\n전말:1200"), calls);
	}

	@Test
	void fallsBackToStatsWhenTheSummaryIsBlank() {
		BurstSummaryService service = service(new ArticleSummaryResult("  ", 30L));

		BurstSummaryReport report = service.summarize(TASK);

		assertEquals(new BurstSummaryReport(SummaryOutcome.STATS_EMPTY, 30L), report);
		assertEquals(List.of("status:PROCESSING", "summary:" + STATS + ":30"), calls);
	}

	@Test
	void propagatesAnUnavailableSummaryWithoutTouchingTheCard() {
		BurstSummaryService service = new BurstSummaryService(
				(wiki, title, editCount) -> {
					throw new SummaryUnavailableException(new IllegalStateException("timeout"));
				},
				notifications,
				task -> CompletableFuture.completedFuture(null));

		assertThrows(SummaryUnavailableException.class, () -> service.summarize(TASK));
		assertEquals(List.of("status:PROCESSING"), calls);
	}

	@Test
	void givingUpShowsStatsWithZeroElapsed() {
		BurstSummaryService service = service(new ArticleSummaryResult("", 0L));

		service.fallBackToStats(TASK);

		assertEquals(List.of("summary:" + STATS + ":0"), calls);
	}

	private BurstSummaryService service(ArticleSummaryResult result) {
		return new BurstSummaryService(
				(wiki, title, editCount) -> result, notifications, task -> CompletableFuture.completedFuture(null));
	}

}
