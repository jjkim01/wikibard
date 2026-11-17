package com.tony.pelton.core.port.out;

import com.tony.pelton.core.model.BurstHistory;
import com.tony.pelton.core.model.SummaryOutcome;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * 속보 이력을 저장하고 조회하는 아웃바운드 포트.
 * 쓰기는 실시간 흐름을 막지 않도록 구현이 실패를 삼키고 자체 지표로 남긴다.
 * 조회 실패는 예외로 전달한다.
 */
public interface BurstHistoryPort {

	/**
	 * 감지한 속보를 요약 대기 상태로 저장한다.
	 */
	void recordDetected(BurstHistory history);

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

}
