package com.tony.wikibard.support;

import com.tony.wikibard.core.model.BurstSummaryReport;
import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.model.RetryOutcome;
import com.tony.wikibard.core.model.SummaryOutcome;
import com.tony.wikibard.core.port.in.BurstSummaryUseCase;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public class RecordingBurstSummaryUseCase implements BurstSummaryUseCase {

	private final List<BurstTask> enqueued = new ArrayList<>();

	private final List<UUID> retried = new ArrayList<>();

	private RetryOutcome retryOutcome = RetryOutcome.QUEUED;

	public List<BurstTask> enqueued() {
		return enqueued;
	}

	public List<UUID> retried() {
		return retried;
	}

	public void answerRetryWith(RetryOutcome outcome) {
		this.retryOutcome = outcome;
	}

	@Override
	public RetryOutcome retry(UUID burstId) {
		retried.add(burstId);
		return retryOutcome;
	}

	@Override
	public void enqueue(BurstTask task) {
		enqueued.add(task);
	}

	@Override
	public BurstSummaryReport summarize(BurstTask task) {
		throw new UnsupportedOperationException();
	}

	@Override
	public void fallBackToStats(BurstTask task, SummaryOutcome reason) {
		throw new UnsupportedOperationException();
	}

}
