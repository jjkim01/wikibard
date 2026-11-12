package com.tony.pelton.core.port.out;

/**
 * 두 줄 요약과 그 요약에 든 총 소요 시간.
 */
public record ArticleSummaryResult(String text, long totalElapsedMs) {
}
