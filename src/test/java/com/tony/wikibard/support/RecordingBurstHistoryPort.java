package com.tony.wikibard.support;

import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.SummaryOutcome;
import com.tony.wikibard.core.port.out.BurstHistoryPort;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public class RecordingBurstHistoryPort implements BurstHistoryPort {

	private final List<String> calls = new ArrayList<>();

	/**
	 * 호출 순서를 "processing:id", "summary:id:OUTCOME:요약:elapsedMs" 형태로 남긴다.
	 */
	public List<String> calls() {
		return calls;
	}

	@Override
	public void recordProcessing(UUID id) {
		calls.add("processing:" + id);
	}

	@Override
	public void recordSummary(UUID id, SummaryOutcome outcome, String summary, long elapsedMs, Instant summarizedAt) {
		calls.add("summary:" + id + ":" + outcome + ":" + summary + ":" + elapsedMs);
	}

	@Override
	public List<BurstHistory> findRecent(int limit) {
		return List.of();
	}

}
