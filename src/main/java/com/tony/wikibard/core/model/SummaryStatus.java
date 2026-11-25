package com.tony.wikibard.core.model;

/**
 * 속보 요약의 진행 상태. COMPLETED와 FALLBACK이 최종 상태다.
 */
public enum SummaryStatus {

	PENDING,
	PROCESSING,
	COMPLETED,
	FALLBACK

}
