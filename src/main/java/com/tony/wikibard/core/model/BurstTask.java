package com.tony.wikibard.core.model;

import java.util.UUID;

/**
 * 속보 판정 직후 요약 워커로 넘기는 작업.
 *
 * @param wiki        위키 식별자
 * @param title       문서 제목
 * @param editCount   최근 10분 편집 횟수
 * @param stats       카드에 먼저 올린 편집 횟수 문구
 * @param triggeredAt 속보를 판정한 시각 (epoch millis)
 * @param burstId     이력과 카드를 잇는 속보 식별자. 식별자가 없던 시절의 큐 메시지와 수동 재시도에서는 null이다.
 */
public record BurstTask(String wiki, String title, long editCount, String stats, long triggeredAt, UUID burstId) {
}
