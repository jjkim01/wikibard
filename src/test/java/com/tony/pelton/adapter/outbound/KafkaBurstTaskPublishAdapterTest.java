package com.tony.pelton.adapter.outbound;

import com.tony.pelton.adapter.support.KafkaTopics;
import com.tony.pelton.adapter.support.PeltonMeters;
import com.tony.pelton.core.model.BurstTask;
import com.tony.pelton.core.port.out.NotificationPort;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaBurstTaskPublishAdapterTest {

	private static final String STATS = "최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1";

	@Test
	void recordsAPublishFailureAndFallsBackToStats() {
		@SuppressWarnings("unchecked")
		KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
		when(kafkaTemplate.send(eq(KafkaTopics.BURST_SUMMARY_TOPIC), anyString(), anyString()))
				.thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker")));
		NotificationPort notificationPort = mock(NotificationPort.class);
		SimpleMeterRegistry registry = new SimpleMeterRegistry();
		KafkaBurstTaskPublishAdapter adapter = new KafkaBurstTaskPublishAdapter(
				kafkaTemplate, JsonMapper.builder().build(), notificationPort, registry);
		BurstTask task = new BurstTask("enwiki", "Pelton", 3L, STATS, 1_700_000_000_000L);

		adapter.publish(task);

		assertEquals(1d, registry.counter(PeltonMeters.SUMMARY_OUTCOME, PeltonMeters.TAG_RESULT, PeltonMeters.STATS_PUBLISH_FAILED).count());
		verify(notificationPort).updateStatus("enwiki", "Pelton", "FAILED");
		verify(notificationPort).updateSummary("enwiki", "Pelton", STATS, 0L);
	}

}
