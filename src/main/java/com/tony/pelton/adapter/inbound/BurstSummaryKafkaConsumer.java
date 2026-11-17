package com.tony.pelton.adapter.inbound;

import com.tony.pelton.adapter.support.KafkaTopics;
import com.tony.pelton.adapter.support.PeltonMeters;
import com.tony.pelton.core.model.BurstTask;
import com.tony.pelton.core.port.out.ArticleSummaryPort;
import com.tony.pelton.core.port.out.ArticleSummaryResult;
import com.tony.pelton.core.port.out.NotificationPort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.util.List;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * 속보 요약 작업을 파티션 하나에서 한 건씩 꺼내 카드를 갱신한다.
 */
@Component
public class BurstSummaryKafkaConsumer {

	private static final Logger log = LoggerFactory.getLogger(BurstSummaryKafkaConsumer.class);

	private final ObjectMapper objectMapper;

	private final ArticleSummaryPort articleSummaryPort;

	private final NotificationPort notificationPort;

	private final Clock clock;

	private final MeterRegistry meterRegistry;

	public BurstSummaryKafkaConsumer(
			ObjectMapper objectMapper,
			ArticleSummaryPort articleSummaryPort,
			NotificationPort notificationPort,
			Clock clock,
			MeterRegistry meterRegistry) {
		this.objectMapper = objectMapper;
		this.articleSummaryPort = articleSummaryPort;
		this.notificationPort = notificationPort;
		this.clock = clock;
		this.meterRegistry = meterRegistry;
		PeltonMeters.register(meterRegistry);
	}

	@KafkaListener(topics = KafkaTopics.BURST_SUMMARY_TOPIC, groupId = "pelton-burst-summary-group", concurrency = "1")
	public void consume(String payload) {
		BurstTask task = objectMapper.readValue(payload, BurstTask.class);
		if (task == null) {
			throw new InvalidKafkaPayloadException("속보 요약 작업이 비어 있습니다.");
		}
		long waitMs = clock.millis() - task.triggeredAt();
		log.info("[BURST-TASK-QUEUE] wait={}ms title={}", waitMs, task.title());
		PeltonMeters.recordQueueWait(meterRegistry, waitMs);
		notificationPort.updateStatus(task.wiki(), task.title(), "PROCESSING");
		ArticleSummaryResult result = articleSummaryPort.summarizeMeasured(
				task.wiki(), task.title(), task.editCount(), List.of(), "");
		if (result == null || result.text() == null || result.text().isBlank()) {
			PeltonMeters.outcome(meterRegistry, PeltonMeters.STATS_EMPTY);
			long elapsed = result == null ? 0L : result.totalElapsedMs();
			notificationPort.updateSummary(task.wiki(), task.title(), task.stats(), elapsed);
			return;
		}
		PeltonMeters.outcome(meterRegistry, PeltonMeters.AI);
		PeltonMeters.recordSummaryDuration(meterRegistry, result.totalElapsedMs());
		notificationPort.updateSummary(task.wiki(), task.title(), result.text().strip(), result.totalElapsedMs());
	}

	public void giveUp(String payload) {
		BurstTask task;
		try {
			task = objectMapper.readValue(payload, BurstTask.class);
		}
		catch (RuntimeException ex) {
			log.warn("속보 요약 작업을 읽지 못했습니다.", ex);
			return;
		}
		if (task == null) {
			log.warn("속보 요약 작업을 읽지 못했습니다.");
			return;
		}
		PeltonMeters.outcome(meterRegistry, PeltonMeters.STATS_EXHAUSTED);
		notificationPort.updateSummary(task.wiki(), task.title(), task.stats(), 0L);
	}

}
