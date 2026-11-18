package com.tony.pelton.core.service;

import com.tony.pelton.core.model.BurstSummaryReport;
import com.tony.pelton.core.model.BurstTask;
import com.tony.pelton.core.model.SummaryOutcome;
import com.tony.pelton.core.port.in.BurstSummaryUseCase;
import com.tony.pelton.core.port.out.ArticleSummaryPort;
import com.tony.pelton.core.port.out.ArticleSummaryResult;
import com.tony.pelton.core.port.out.BurstHistoryPort;
import com.tony.pelton.core.port.out.BurstNotificationPort;
import com.tony.pelton.core.port.out.BurstTaskPublishPort;

import java.time.Clock;
import java.time.Instant;

public final class BurstSummaryService implements BurstSummaryUseCase {

	static final String STATUS_PROCESSING = "PROCESSING";

	static final String STATUS_FAILED = "FAILED";

	private final ArticleSummaryPort articleSummaryPort;

	private final BurstNotificationPort notificationPort;

	private final BurstTaskPublishPort burstTaskPublishPort;

	private final BurstHistoryPort burstHistoryPort;

	private final Clock clock;

	public BurstSummaryService(
			ArticleSummaryPort articleSummaryPort,
			BurstNotificationPort notificationPort,
			BurstTaskPublishPort burstTaskPublishPort,
			BurstHistoryPort burstHistoryPort,
			Clock clock) {
		this.articleSummaryPort = articleSummaryPort;
		this.notificationPort = notificationPort;
		this.burstTaskPublishPort = burstTaskPublishPort;
		this.burstHistoryPort = burstHistoryPort;
		this.clock = clock;
	}

	@Override
	public void enqueue(BurstTask task) {
		burstTaskPublishPort.publish(task).whenComplete((ignored, failure) -> {
			if (failure != null) {
				notificationPort.updateStatus(task.wiki(), task.title(), STATUS_FAILED);
				fallBackToStats(task, SummaryOutcome.STATS_PUBLISH_FAILED);
			}
		});
	}

	@Override
	public BurstSummaryReport summarize(BurstTask task) {
		notificationPort.updateStatus(task.wiki(), task.title(), STATUS_PROCESSING);
		if (task.burstId() != null) {
			burstHistoryPort.recordProcessing(task.burstId());
		}
		ArticleSummaryResult result = articleSummaryPort.summarize(task.wiki(), task.title(), task.editCount());
		long elapsed = result == null ? 0L : result.totalElapsedMs();
		if (result == null || result.text() == null || result.text().isBlank()) {
			notificationPort.updateSummary(task.wiki(), task.title(), task.stats(), elapsed);
			recordSummary(task, SummaryOutcome.STATS_EMPTY, null, elapsed);
			return new BurstSummaryReport(SummaryOutcome.STATS_EMPTY, elapsed);
		}
		String summary = result.text().strip();
		notificationPort.updateSummary(task.wiki(), task.title(), summary, elapsed);
		recordSummary(task, SummaryOutcome.AI, summary, elapsed);
		return new BurstSummaryReport(SummaryOutcome.AI, elapsed);
	}

	@Override
	public void fallBackToStats(BurstTask task, SummaryOutcome reason) {
		notificationPort.updateSummary(task.wiki(), task.title(), task.stats(), 0L);
		recordSummary(task, reason, null, 0L);
	}

	private void recordSummary(BurstTask task, SummaryOutcome outcome, String summary, long elapsedMs) {
		if (task.burstId() != null) {
			burstHistoryPort.recordSummary(task.burstId(), outcome, summary, elapsedMs, Instant.now(clock));
		}
	}

}
