package com.tony.pelton.core.model;

/**
 * 속보 판정 직후 요약 워커로 넘기는 작업.
 *
 * @param wiki        위키 식별자
 * @param title       문서 제목
 * @param editCount   최근 5분 편집 횟수
 * @param stats       카드에 먼저 올린 통계 문구
 * @param triggeredAt 속보를 판정한 시각 (epoch millis)
 */
public record BurstTask(String wiki, String title, long editCount, String stats, long triggeredAt) {
}
