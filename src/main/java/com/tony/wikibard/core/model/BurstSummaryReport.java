package com.tony.wikibard.core.model;

/**
 * 요약 작업 한 건의 결과와 요약에 든 시간.
 */
public record BurstSummaryReport(SummaryOutcome outcome, long elapsedMs) {
}
