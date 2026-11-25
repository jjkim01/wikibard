package com.tony.wikibard.core.port.in;

import com.tony.wikibard.core.model.BurstSummaryReport;
import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.model.SummaryOutcome;

/**
 * 속보 요약 작업을 큐에 넣고, 꺼내 처리하고, 실패하면 통계 문구로 되돌리는 인바운드 유스케이스.
 */
public interface BurstSummaryUseCase {

	/**
	 * 작업을 아웃박스에 저장해 큐 발행을 맡긴다. 저장하지 못하면 호출자에게 예외 대신 통계 문구 폴백으로 알린다.
	 */
	void enqueue(BurstTask task);

	/**
	 * 큐에서 꺼낸 작업을 요약해 카드를 갱신한다.
	 * 모델 호출이 실패하면 {@link com.tony.wikibard.core.port.out.SummaryUnavailableException}을 그대로 던진다.
	 */
	BurstSummaryReport summarize(BurstTask task);

	/**
	 * 요약을 포기하고 카드를 통계 문구로 확정한다.
	 */
	void fallBackToStats(BurstTask task, SummaryOutcome reason);

}
