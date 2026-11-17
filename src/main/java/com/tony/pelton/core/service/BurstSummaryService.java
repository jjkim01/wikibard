package com.tony.pelton.core.service;

import com.tony.pelton.core.model.BurstSummaryReport;
import com.tony.pelton.core.model.BurstTask;
import com.tony.pelton.core.model.SummaryOutcome;
import com.tony.pelton.core.port.in.BurstSummaryUseCase;
import com.tony.pelton.core.port.out.ArticleSummaryPort;
import com.tony.pelton.core.port.out.ArticleSummaryResult;
import com.tony.pelton.core.port.out.BurstTaskPublishPort;
import com.tony.pelton.core.port.out.NotificationPort;

public final class BurstSummaryService implements BurstSummaryUseCase {

	static final String STATUS_PROCESSING = "PROCESSING";

	static final String STATUS_FAILED = "FAILED";

	private final ArticleSummaryPort articleSummaryPort;

	private final NotificationPort notificationPort;

	private final BurstTaskPublishPort burstTaskPublishPort;

	public BurstSummaryService(
			ArticleSummaryPort articleSummaryPort,
			NotificationPort notificationPort,
			BurstTaskPublishPort burstTaskPublishPort) {
		this.articleSummaryPort = articleSummaryPort;
		this.notificationPort = notificationPort;
		this.burstTaskPublishPort = burstTaskPublishPort;
	}

	@Override
	public void enqueue(BurstTask task) {
		burstTaskPublishPort.publish(task).whenComplete((ignored, failure) -> {
			if (failure != null) {
				notificationPort.updateStatus(task.wiki(), task.title(), STATUS_FAILED);
				fallBackToStats(task);
			}
		});
	}

	@Override
	public BurstSummaryReport summarize(BurstTask task) {
		notificationPort.updateStatus(task.wiki(), task.title(), STATUS_PROCESSING);
		ArticleSummaryResult result = articleSummaryPort.summarize(task.wiki(), task.title(), task.editCount());
		long elapsed = result == null ? 0L : result.totalElapsedMs();
		if (result == null || result.text() == null || result.text().isBlank()) {
			notificationPort.updateSummary(task.wiki(), task.title(), task.stats(), elapsed);
			return new BurstSummaryReport(SummaryOutcome.STATS_EMPTY, elapsed);
		}
		notificationPort.updateSummary(task.wiki(), task.title(), result.text().strip(), elapsed);
		return new BurstSummaryReport(SummaryOutcome.AI, elapsed);
	}

	@Override
	public void fallBackToStats(BurstTask task) {
		notificationPort.updateSummary(task.wiki(), task.title(), task.stats(), 0L);
	}

}
