package com.tony.wikibard.core.model;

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

	/**
	 * 이 결과로 요약이 끝났을 때의 최종 상태. AI 요약만 완료이고 나머지는 편집 횟수 문구 폴백이다.
	 */
	public SummaryStatus finalStatus() {
		return this == AI ? SummaryStatus.COMPLETED : SummaryStatus.FALLBACK;
	}

}
