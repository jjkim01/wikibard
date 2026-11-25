package com.tony.wikibard.config;

import org.junit.jupiter.api.Test;
import org.springframework.util.backoff.BackOffExecution;

import static org.junit.jupiter.api.Assertions.assertEquals;

class KafkaErrorHandlingConfigTest {

	private static final String SUMMARY = "wiki-burst-summary";

	private static final String RECENT_CHANGE = "wiki-recentchange";

	@Test
	void retriesTheSummaryTopicOnceAfterTwoSeconds() {
		BackOffExecution execution = KafkaErrorHandlingConfig.backOffFor(SUMMARY, SUMMARY, RECENT_CHANGE).start();

		assertEquals(2_000L, execution.nextBackOff());
		assertEquals(BackOffExecution.STOP, execution.nextBackOff());
	}

	@Test
	void retriesRecentChangeTwiceWithExponentialBackoff() {
		BackOffExecution execution = KafkaErrorHandlingConfig.backOffFor(RECENT_CHANGE, SUMMARY, RECENT_CHANGE).start();

		assertEquals(200L, execution.nextBackOff());
		assertEquals(400L, execution.nextBackOff());
		assertEquals(BackOffExecution.STOP, execution.nextBackOff());
	}

	@Test
	void doesNotRetryAnyOtherTopic() {
		BackOffExecution execution = KafkaErrorHandlingConfig.backOffFor("wiki-other", SUMMARY, RECENT_CHANGE).start();

		assertEquals(BackOffExecution.STOP, execution.nextBackOff());
	}

}
