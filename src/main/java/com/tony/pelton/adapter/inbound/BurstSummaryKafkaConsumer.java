package com.tony.pelton.adapter.inbound;

import com.tony.pelton.adapter.support.KafkaTopics;
import com.tony.pelton.adapter.support.PeltonMeters;
import com.tony.pelton.core.model.BurstSummaryReport;
import com.tony.pelton.core.model.BurstTask;
import com.tony.pelton.core.model.SummaryOutcome;
import com.tony.pelton.core.port.in.BurstSummaryUseCase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * 속보 요약 작업을 파티션 하나에서 한 건씩 꺼내 카드를 갱신한다.
 */
@Component
public class BurstSummaryKafkaConsumer {

	private static final Logger log = LoggerFactory.getLogger(BurstSummaryKafkaConsumer.class);

	private final ObjectMapper objectMapper;

	private final BurstSummaryUseCase burstSummaryUseCase;

	private final Clock clock;

	private final MeterRegistry meterRegistry;

	public BurstSummaryKafkaConsumer(
			ObjectMapper objectMapper,
			BurstSummaryUseCase burstSummaryUseCase,
			Clock clock,
			MeterRegistry meterRegistry) {
		this.objectMapper = objectMapper;
		this.burstSummaryUseCase = burstSummaryUseCase;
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
		BurstSummaryReport report = burstSummaryUseCase.summarize(task);
		PeltonMeters.outcome(meterRegistry, report.outcome().value());
		if (report.outcome() == SummaryOutcome.AI) {
			PeltonMeters.recordSummaryDuration(meterRegistry, report.elapsedMs());
		}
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
		PeltonMeters.outcome(meterRegistry, SummaryOutcome.STATS_EXHAUSTED.value());
		burstSummaryUseCase.fallBackToStats(task, SummaryOutcome.STATS_EXHAUSTED);
	}

}
