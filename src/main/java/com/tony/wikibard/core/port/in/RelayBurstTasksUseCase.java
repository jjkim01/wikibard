package com.tony.wikibard.core.port.in;

import com.tony.wikibard.core.model.OutboxRelayReport;

/**
 * 아웃박스에 쌓인 요약 작업을 큐로 발행하는 인바운드 유스케이스. 주기적으로 호출된다.
 * 발행은 적어도 한 번(at-least-once)이라, 발행 직후 삭제 전에 장애가 나면 같은 작업이 두 번 나갈 수 있다.
 */
public interface RelayBurstTasksUseCase {

	/**
	 * 쌓인 작업을 저장한 순서대로 발행한다. 발행에 실패하면 거기서 멈추고 남은 작업은 다음 회차로 미룬다.
	 * 아웃박스를 읽거나 지우지 못하면 예외를 그대로 던진다.
	 */
	OutboxRelayReport relayPending();

}
