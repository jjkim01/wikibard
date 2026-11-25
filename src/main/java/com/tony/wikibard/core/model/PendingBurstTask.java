package com.tony.wikibard.core.model;

/**
 * 아웃박스에 저장됐지만 아직 요약 큐로 발행하지 못한 작업.
 *
 * @param id   아웃박스 행의 식별자. 저장한 순서대로 커진다.
 * @param task 발행할 요약 작업
 */
public record PendingBurstTask(long id, BurstTask task) {
}
