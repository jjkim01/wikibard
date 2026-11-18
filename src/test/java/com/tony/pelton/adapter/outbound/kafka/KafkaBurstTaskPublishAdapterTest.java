package com.tony.pelton.adapter.outbound.kafka;

import com.tony.pelton.adapter.shared.KafkaTopics;
import com.tony.pelton.adapter.shared.PeltonMeters;
import com.tony.pelton.core.model.BurstTask;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class KafkaBurstTaskPublishAdapterTest {

	private static final String STATS = "최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1";

	private static final BurstTask TASK = new BurstTask("enwiki", "Pelton", 3L, STATS, 1_700_000_000_000L, null);

	private final SimpleMeterRegistry registry = new SimpleMeterRegistry();

	@SuppressWarnings("unchecked")
	private final KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);

	private final KafkaBurstTaskPublishAdapter adapter = new KafkaBurstTaskPublishAdapter(
			kafkaTemplate, JsonMapper.builder().build(), registry);

	@Test
	void failsTheFutureAndRecordsTheOutcomeWhenTheBrokerRejects() {
		when(kafkaTemplate.send(eq(KafkaTopics.BURST_SUMMARY_TOPIC), anyString(), anyString()))
				.thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker")));

		CompletableFuture<Void> published = adapter.publish(TASK);

		assertTrue(published.isCompletedExceptionally());
		assertEquals(1d, registry.counter(PeltonMeters.SUMMARY_OUTCOME, PeltonMeters.TAG_RESULT, PeltonMeters.STATS_PUBLISH_FAILED).count());
	}

	@Test
	void completesTheFutureWithoutAnOutcomeWhenTheBrokerAccepts() {
		when(kafkaTemplate.send(eq(KafkaTopics.BURST_SUMMARY_TOPIC), anyString(), anyString()))
				.thenReturn(CompletableFuture.completedFuture(null));

		CompletableFuture<Void> published = adapter.publish(TASK);

		assertFalse(published.isCompletedExceptionally());
		assertEquals(0d, registry.counter(PeltonMeters.SUMMARY_OUTCOME, PeltonMeters.TAG_RESULT, PeltonMeters.STATS_PUBLISH_FAILED).count());
	}

}
