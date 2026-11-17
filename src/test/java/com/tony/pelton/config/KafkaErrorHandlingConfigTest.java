package com.tony.pelton.config;

import com.tony.pelton.adapter.support.KafkaTopics;
import org.junit.jupiter.api.Test;
import org.springframework.util.backoff.BackOffExecution;

import static org.junit.jupiter.api.Assertions.assertEquals;

class KafkaErrorHandlingConfigTest {

	@Test
	void retriesTheSummaryTopicOnceAfterTwoSeconds() {
		BackOffExecution execution = KafkaErrorHandlingConfig.backOffFor(KafkaTopics.BURST_SUMMARY_TOPIC).start();

		assertEquals(2_000L, execution.nextBackOff());
		assertEquals(BackOffExecution.STOP, execution.nextBackOff());
	}

	@Test
	void retriesRecentChangeTwiceWithExponentialBackoff() {
		BackOffExecution execution = KafkaErrorHandlingConfig.backOffFor(KafkaTopics.WIKI_RECENTCHANGE_TOPIC).start();

		assertEquals(200L, execution.nextBackOff());
		assertEquals(400L, execution.nextBackOff());
		assertEquals(BackOffExecution.STOP, execution.nextBackOff());
	}

	@Test
	void doesNotRetryAnyOtherTopic() {
		BackOffExecution execution = KafkaErrorHandlingConfig.backOffFor("wiki-other").start();

		assertEquals(BackOffExecution.STOP, execution.nextBackOff());
	}

}
