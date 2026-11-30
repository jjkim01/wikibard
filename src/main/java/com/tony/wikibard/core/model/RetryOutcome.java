package com.tony.wikibard.core.model;

/**
 * 요약 재시도 요청의 결과.
 */
public enum RetryOutcome {

	/** 재시도를 받아 요약 작업을 다시 큐에 넣었다. */
	QUEUED,

	/** 해당 식별자의 속보 이력이 없다. */
	NOT_FOUND,

	/** 요약이 실패한 상태가 아니거나, 시도 횟수를 다 썼거나, 다른 재시도가 먼저 접수됐다. */
	NOT_RETRYABLE,

	/** 같은 요청자가 짧은 시간에 재시도를 너무 많이 보냈다. */
	RATE_LIMITED

}
