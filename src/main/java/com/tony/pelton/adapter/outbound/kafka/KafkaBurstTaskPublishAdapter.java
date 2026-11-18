package com.tony.pelton.adapter.outbound.kafka;

import com.tony.pelton.adapter.shared.PeltonMeters;
import com.tony.pelton.core.model.BurstTask;
import com.tony.pelton.core.model.SummaryOutcome;
import com.tony.pelton.core.port.out.BurstTaskPublishPort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import io.micrometer.core.instrument.MeterRegistry;

import java.util.concurrent.CompletableFuture;

/**
 * 속보 요약 작업을 단일 파티션 토픽으로 넘긴다.
 */
@Component
public class KafkaBurstTaskPublishAdapter implements BurstTaskPublishPort {

	private static final Logger log = LoggerFactory.getLogger(KafkaBurstTaskPublishAdapter.class);

	private final KafkaTemplate<String, String> kafkaTemplate;

	private final ObjectMapper objectMapper;

	private final MeterRegistry meterRegistry;

	private final String topic;

	public KafkaBurstTaskPublishAdapter(
			KafkaTemplate<String, String> kafkaTemplate,
			ObjectMapper objectMapper,
			MeterRegistry meterRegistry,
			@Value("${pelton.kafka.topic.burst-summary}") String topic) {
		this.kafkaTemplate = kafkaTemplate;
		this.objectMapper = objectMapper;
		this.meterRegistry = meterRegistry;
		this.topic = topic;
	}

	@Override
	public CompletableFuture<Void> publish(BurstTask task) {
		try {
			String value = objectMapper.writeValueAsString(task);
			return kafkaTemplate.send(topic, task.wiki() + ":" + task.title(), value)
					.<Void>thenApply(result -> null)
					.whenComplete((ignored, ex) -> {
						if (ex != null) {
							recordFailure(task, ex);
						}
					});
		}
		catch (RuntimeException ex) {
			recordFailure(task, ex);
			return CompletableFuture.failedFuture(ex);
		}
	}

	private void recordFailure(BurstTask task, Throwable ex) {
		log.warn("속보 요약 작업을 발행하지 못했습니다. title={}", task.title(), ex);
		PeltonMeters.outcome(meterRegistry, SummaryOutcome.STATS_PUBLISH_FAILED.value());
	}

}
