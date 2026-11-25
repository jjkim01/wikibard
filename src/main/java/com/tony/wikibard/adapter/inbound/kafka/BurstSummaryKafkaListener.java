package com.tony.wikibard.adapter.inbound.kafka;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import com.tony.wikibard.core.model.BurstSummaryReport;
import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.model.SummaryOutcome;
import com.tony.wikibard.core.port.in.BurstSummaryUseCase;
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
public class BurstSummaryKafkaListener {

	private static final Logger log = LoggerFactory.getLogger(BurstSummaryKafkaListener.class);

	private final ObjectMapper objectMapper;

	private final BurstSummaryUseCase burstSummaryUseCase;

	private final Clock clock;

	private final MeterRegistry meterRegistry;

	public BurstSummaryKafkaListener(
			ObjectMapper objectMapper,
			BurstSummaryUseCase burstSummaryUseCase,
			Clock clock,
			MeterRegistry meterRegistry) {
		this.objectMapper = objectMapper;
		this.burstSummaryUseCase = burstSummaryUseCase;
		this.clock = clock;
		this.meterRegistry = meterRegistry;
	}

	@KafkaListener(topics = "${wikibard.kafka.topic.burst-summary}", groupId = "wikibard-burst-summary-group", concurrency = "1")
	public void consume(String payload) {
		BurstTask task = objectMapper.readValue(payload, BurstTask.class);
		if (task == null) {
			throw new InvalidKafkaPayloadException("속보 요약 작업이 비어 있습니다.");
		}
		long waitMs = clock.millis() - task.triggeredAt();
		log.info("[BURST-TASK-QUEUE] wait={}ms title={}", waitMs, task.title());
		WikibardMeters.recordQueueWait(meterRegistry, waitMs);
		BurstSummaryReport report = burstSummaryUseCase.summarize(task);
		WikibardMeters.outcome(meterRegistry, report.outcome().value());
		if (report.outcome() == SummaryOutcome.AI) {
			WikibardMeters.recordSummaryDuration(meterRegistry, report.elapsedMs());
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
		WikibardMeters.outcome(meterRegistry, SummaryOutcome.STATS_EXHAUSTED.value());
		burstSummaryUseCase.fallBackToStats(task, SummaryOutcome.STATS_EXHAUSTED);
	}

}
