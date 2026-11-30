package com.tony.wikibard.core.port.in;

import com.tony.wikibard.core.model.BurstSummaryReport;
import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.model.RetryOutcome;
import com.tony.wikibard.core.model.SummaryOutcome;

import java.util.UUID;

/**
 * 속보 요약 작업을 큐에 넣고, 꺼내 처리하고, 실패하면 통계 문구로 되돌리는 인바운드 유스케이스.
 */
public interface BurstSummaryUseCase {

	/**
	 * 작업을 아웃박스에 저장해 큐 발행을 맡긴다. 저장하지 못하면 호출자에게 예외 대신 통계 문구 폴백으로 알린다.
	 */
	void enqueue(BurstTask task);

	/**
	 * 요약이 실패한 속보를 다시 요약한다. 문서 정보는 요청이 아니라 저장된 이력에서 가져온다.
	 * 실패한 상태(FALLBACK)이고 시도 횟수가 남았을 때만, 동시에 여러 번 눌러도 한 번만 받는다.
	 * 같은 요청자(requester, 예: 클라이언트 IP)의 재시도는 정해진 시간 안에 정해진 횟수까지만 받는다.
	 */
	RetryOutcome retry(UUID burstId, String requester);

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
