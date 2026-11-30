package com.tony.wikibard.core.service;

import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.BurstStats;
import com.tony.wikibard.core.model.BurstSummaryReport;
import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.model.RetryOutcome;
import com.tony.wikibard.core.model.SummaryOutcome;
import com.tony.wikibard.core.model.SummaryStatus;
import com.tony.wikibard.core.port.in.BurstSummaryUseCase;
import com.tony.wikibard.core.port.out.ArticleSummaryPort;
import com.tony.wikibard.core.port.out.ArticleSummaryResult;
import com.tony.wikibard.core.port.out.BurstHistoryPort;
import com.tony.wikibard.core.port.out.BurstNotificationPort;
import com.tony.wikibard.core.port.out.BurstTaskOutboxPort;
import com.tony.wikibard.core.port.out.RateLimitPort;

import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

public final class BurstSummaryService implements BurstSummaryUseCase {

	static final String STATUS_PROCESSING = "PROCESSING";

	static final String STATUS_FAILED = "FAILED";

	/**
	 * 요약 처리를 시작한 횟수(Kafka 재전달과 수동 재시도 포함)가 이만큼 되면 더 재시도하지 않는다.
	 */
	static final int SUMMARY_ATTEMPT_LIMIT = 5;

	/**
	 * 같은 요청자가 RETRY_RATE_WINDOW_MILLIS 안에 보낼 수 있는 재시도 수. 로그인 없는 공개 API라 요청자 단위로 남용을 막는다.
	 */
	static final int RETRY_RATE_LIMIT = 10;

	static final long RETRY_RATE_WINDOW_MILLIS = 60_000L;

	private final ArticleSummaryPort articleSummaryPort;

	private final BurstNotificationPort notificationPort;

	private final BurstTaskOutboxPort burstTaskOutboxPort;

	private final BurstHistoryPort burstHistoryPort;

	private final RateLimitPort rateLimitPort;

	private final Clock clock;

	public BurstSummaryService(
			ArticleSummaryPort articleSummaryPort,
			BurstNotificationPort notificationPort,
			BurstTaskOutboxPort burstTaskOutboxPort,
			BurstHistoryPort burstHistoryPort,
			RateLimitPort rateLimitPort,
			Clock clock) {
		this.articleSummaryPort = articleSummaryPort;
		this.notificationPort = notificationPort;
		this.burstTaskOutboxPort = burstTaskOutboxPort;
		this.burstHistoryPort = burstHistoryPort;
		this.rateLimitPort = rateLimitPort;
		this.clock = clock;
	}

	@Override
	public void enqueue(BurstTask task) {
		if (!burstTaskOutboxPort.save(task)) {
			notificationPort.updateStatus(task.wiki(), task.title(), STATUS_FAILED);
			fallBackToStats(task, SummaryOutcome.STATS_PUBLISH_FAILED);
		}
	}

	@Override
	public RetryOutcome retry(UUID burstId, String requester) {
		if (!rateLimitPort.tryAcquire("retry:" + requester, RETRY_RATE_LIMIT, RETRY_RATE_WINDOW_MILLIS)) {
			return RetryOutcome.RATE_LIMITED;
		}
		Optional<BurstHistory> found = burstHistoryPort.findById(burstId);
		if (found.isEmpty()) {
			return RetryOutcome.NOT_FOUND;
		}
		BurstHistory history = found.get();
		if (history.summaryStatus() != SummaryStatus.FALLBACK || history.summaryAttempts() >= SUMMARY_ATTEMPT_LIMIT) {
			return RetryOutcome.NOT_RETRYABLE;
		}
		if (!burstHistoryPort.claimRetry(burstId, SUMMARY_ATTEMPT_LIMIT)) {
			return RetryOutcome.NOT_RETRYABLE;
		}
		String stats = BurstStats.format(history.editCount(), history.humanEditCount(), history.uniqueEditorCount());
		enqueue(new BurstTask(history.wiki(), history.title(), history.editCount(), stats, clock.millis(), burstId));
		return RetryOutcome.QUEUED;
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
