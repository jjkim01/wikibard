package com.tony.pelton.core.model;

/**
 * 속보 요약 작업이 끝난 결과. 값은 지표 태그로도 쓰인다.
 */
public enum SummaryOutcome {

	AI("ai"),
	STATS_EMPTY("stats_empty"),
	STATS_EXHAUSTED("stats_exhausted"),
	STATS_PUBLISH_FAILED("stats_publish_failed");

	private final String value;

	SummaryOutcome(String value) {
		this.value = value;
	}

	public String value() {
		return value;
	}

}
