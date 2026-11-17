package com.tony.pelton.adapter.outbound;

import com.tony.pelton.adapter.support.KafkaTopics;
import com.tony.pelton.adapter.support.PeltonMeters;
import com.tony.pelton.core.model.BurstTask;
import com.tony.pelton.core.port.out.BurstTaskPublishPort;
import com.tony.pelton.core.port.out.NotificationPort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * 속보 요약 작업을 단일 파티션 토픽으로 넘긴다.
 */
@Component
public class KafkaBurstTaskPublishAdapter implements BurstTaskPublishPort {

	private static final Logger log = LoggerFactory.getLogger(KafkaBurstTaskPublishAdapter.class);

	private final KafkaTemplate<String, String> kafkaTemplate;

	private final ObjectMapper objectMapper;

	private final NotificationPort notificationPort;

	private final MeterRegistry meterRegistry;

	public KafkaBurstTaskPublishAdapter(
			KafkaTemplate<String, String> kafkaTemplate,
			ObjectMapper objectMapper,
			NotificationPort notificationPort,
			MeterRegistry meterRegistry) {
		this.kafkaTemplate = kafkaTemplate;
		this.objectMapper = objectMapper;
		this.notificationPort = notificationPort;
		this.meterRegistry = meterRegistry;
		PeltonMeters.register(meterRegistry);
	}

	@Override
	public void publish(BurstTask task) {
		try {
			String value = objectMapper.writeValueAsString(task);
			kafkaTemplate.send(KafkaTopics.BURST_SUMMARY_TOPIC, task.wiki() + ":" + task.title(), value)
					.whenComplete((result, ex) -> {
						if (ex != null) {
							fail(task, ex);
						}
					});
		}
		catch (RuntimeException ex) {
			fail(task, ex);
		}
	}

	private void fail(BurstTask task, Throwable ex) {
		log.warn("속보 요약 작업을 발행하지 못했습니다. title={}", task.title(), ex);
		PeltonMeters.outcome(meterRegistry, PeltonMeters.STATS_PUBLISH_FAILED);
		notificationPort.updateStatus(task.wiki(), task.title(), "FAILED");
		notificationPort.updateSummary(task.wiki(), task.title(), task.stats(), 0L);
	}

}
