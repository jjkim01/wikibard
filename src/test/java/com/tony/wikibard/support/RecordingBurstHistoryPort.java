package com.tony.wikibard.support;

import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.SummaryOutcome;
import com.tony.wikibard.core.model.SummaryStatus;
import com.tony.wikibard.core.port.out.BurstHistoryPort;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

public class RecordingBurstHistoryPort implements BurstHistoryPort {

	private final List<String> calls = new ArrayList<>();

	private final Map<UUID, BurstHistory> stored = new HashMap<>();

	/**
	 * findById와 claimRetry가 돌려줄 이력을 넣어 둔다.
	 */
	public void store(BurstHistory history) {
		stored.put(history.id(), history);
	}

	public Optional<BurstHistory> stored(UUID id) {
		return Optional.ofNullable(stored.get(id));
	}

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

	@Override
	public Optional<BurstHistory> findById(UUID id) {
		return Optional.ofNullable(stored.get(id));
	}

	/**
	 * 저장소의 조건부 갱신처럼, 실패 상태이고 시도 횟수가 남았을 때만 대기 상태로 바꾸고 true를 돌려준다.
	 */
	@Override
	public boolean claimRetry(UUID id, int attemptLimit) {
		calls.add("claimRetry:" + id);
		BurstHistory h = stored.get(id);
		if (h == null || h.summaryStatus() != SummaryStatus.FALLBACK || h.summaryAttempts() >= attemptLimit) {
			return false;
		}
		stored.put(id, new BurstHistory(h.id(), h.wiki(), h.title(), h.editCount(), h.humanEditCount(), h.uniqueEditorCount(),
				SummaryStatus.PENDING, h.summaryOutcome(), h.summary(), h.summaryElapsedMs(), h.summaryAttempts(),
				h.detectedAt(), h.summarizedAt()));
		return true;
	}

}
