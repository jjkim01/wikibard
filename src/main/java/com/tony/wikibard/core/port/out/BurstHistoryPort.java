package com.tony.wikibard.core.port.out;

import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.SummaryOutcome;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * 속보 이력의 요약 진행을 갱신하고 이력을 조회하는 아웃바운드 포트.
 * 이력 행은 감지할 때 {@link BurstTaskOutboxPort#saveDetected}가 요약 작업과 함께 만들고, 이 포트는 그 행을 갱신한다.
 * 쓰기는 실시간 흐름을 막지 않도록 구현이 실패를 삼키고 자체 지표로 남긴다.
 * 조회 실패는 예외로 전달한다.
 */
public interface BurstHistoryPort {

	/**
	 * 요약 처리를 시작했음을 남기고 시도 횟수를 하나 올린다.
	 */
	void recordProcessing(UUID id);

	/**
	 * 요약 결과를 확정한다. 같은 호출을 반복해도 결과는 같다.
	 */
	void recordSummary(UUID id, SummaryOutcome outcome, String summary, long elapsedMs, Instant summarizedAt);

	/**
	 * 감지 시각이 늦은 순으로 최대 limit건을 돌려준다.
	 */
	List<BurstHistory> findRecent(int limit);

	/**
	 * 식별자로 이력 한 건을 찾는다.
	 */
	Optional<BurstHistory> findById(UUID id);

	/**
	 * 요약이 실패한 상태(FALLBACK)이고 시도 횟수가 attemptLimit 미만일 때만 대기 상태(PENDING)로 되돌린다.
	 * 조건 확인과 변경을 한 번에 해서, 동시에 들어온 재시도 가운데 하나만 true를 받는다.
	 * 저장소에 쓰지 못하면 false를 돌려준다.
	 */
	boolean claimRetry(UUID id, int attemptLimit);

}
