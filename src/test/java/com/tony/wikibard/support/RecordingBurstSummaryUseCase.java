package com.tony.wikibard.support;

import com.tony.wikibard.core.model.BurstSummaryReport;
import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.model.SummaryOutcome;
import com.tony.wikibard.core.port.in.BurstSummaryUseCase;

import java.util.ArrayList;
import java.util.List;

public class RecordingBurstSummaryUseCase implements BurstSummaryUseCase {

	private final List<BurstTask> enqueued = new ArrayList<>();

	public List<BurstTask> enqueued() {
		return enqueued;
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
