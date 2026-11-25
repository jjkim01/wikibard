package com.tony.wikibard.adapter.outbound.kafka;

import com.tony.wikibard.core.model.BurstTask;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class KafkaBurstTaskPublishAdapterTest {

	private static final String STATS = "최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1";

	private static final BurstTask TASK = new BurstTask("enwiki", "Wikibard", 3L, STATS, 1_700_000_000_000L, null);

	private static final String TOPIC = "wiki-burst-summary";

	@SuppressWarnings("unchecked")
	private final KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);

	private final KafkaBurstTaskPublishAdapter adapter = new KafkaBurstTaskPublishAdapter(
			kafkaTemplate, JsonMapper.builder().build(), TOPIC);

	@Test
	void failsTheFutureWithoutCountingAnOutcomeWhenTheBrokerRejects() {
		when(kafkaTemplate.send(eq(TOPIC), anyString(), anyString()))
				.thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker")));

		CompletableFuture<Void> published = adapter.publish(TASK);

		assertTrue(published.isCompletedExceptionally());
	}

	@Test
	void completesTheFutureWhenTheBrokerAccepts() {
		when(kafkaTemplate.send(eq(TOPIC), anyString(), anyString()))
				.thenReturn(CompletableFuture.completedFuture(null));

		CompletableFuture<Void> published = adapter.publish(TASK);

		assertFalse(published.isCompletedExceptionally());
	}

}
