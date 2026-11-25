package com.tony.wikibard.core.model;

import java.util.UUID;

/**
 * 감지한 속보를 알릴 때 쓰는 값.
 *
 * @param burstId 속보 식별자
 * @param wiki    위키 식별자
 * @param title   문서 제목
 * @param level   속보 범위
 * @param message 사람이 읽는 속보 문구
 * @param stats   카드에 먼저 올리는 통계 문구
 */
public record BurstAlert(UUID burstId, String wiki, String title, BurstLevel level, String message, String stats) {
}
