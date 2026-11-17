package com.tony.pelton.support;

import com.tony.pelton.core.model.BurstHistory;
import com.tony.pelton.core.model.SummaryOutcome;
import com.tony.pelton.core.port.out.BurstHistoryPort;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public class RecordingBurstHistoryPort implements BurstHistoryPort {

	private final List<BurstHistory> detected = new ArrayList<>();

	private final List<String> calls = new ArrayList<>();

	public List<BurstHistory> detected() {
		return detected;
	}

	/**
	 * 호출 순서를 "processing:id", "summary:id:OUTCOME:요약:elapsedMs" 형태로 남긴다.
	 */
	public List<String> calls() {
		return calls;
	}

	@Override
	public void recordDetected(BurstHistory history) {
		detected.add(history);
		calls.add("detected:" + history.id());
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
		return List.copyOf(detected);
	}

}
