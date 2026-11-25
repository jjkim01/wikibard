package com.tony.wikibard.core.model;

/**
 * 아웃박스 릴레이 한 번의 결과.
 *
 * @param published 이번 회차에 큐로 발행하고 아웃박스에서 지운 작업 수
 * @param failed    발행에 실패해 회차를 중간에 멈췄으면 true. 남은 작업은 다음 회차에 다시 시도한다.
 */
public record OutboxRelayReport(int published, boolean failed) {
}
