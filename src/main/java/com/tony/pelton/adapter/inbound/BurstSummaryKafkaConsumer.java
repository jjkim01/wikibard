package com.tony.pelton.adapter.inbound;

import com.tony.pelton.config.KafkaConfig;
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

	public BurstSummaryKafkaConsumer(
			ObjectMapper objectMapper,
			ArticleSummaryPort articleSummaryPort,
			NotificationPort notificationPort,
			Clock clock) {
		this.objectMapper = objectMapper;
		this.articleSummaryPort = articleSummaryPort;
		this.notificationPort = notificationPort;
		this.clock = clock;
	}

	@KafkaListener(topics = KafkaConfig.BURST_SUMMARY_TOPIC, groupId = "pelton-burst-summary-group", concurrency = "1")
	public void consume(String payload) {
		BurstTask task;
		try {
			task = objectMapper.readValue(payload, BurstTask.class);
		}
		catch (RuntimeException ex) {
			log.warn("속보 요약 작업을 읽지 못했습니다.", ex);
			return;
		}
		if (task == null) {
			return;
		}
		long waitMs = clock.millis() - task.triggeredAt();
		log.info("[BURST-TASK-QUEUE] wait={}ms title={}", waitMs, task.title());
		notificationPort.updateStatus(task.wiki(), task.title(), "PROCESSING");
		ArticleSummaryResult result = measure(task);
		notificationPort.updateSummary(task.wiki(), task.title(), result.text(), result.totalElapsedMs());
	}

	private ArticleSummaryResult measure(BurstTask task) {
		ArticleSummaryResult first = attempt(task);
		if (usable(first)) {
			return first;
		}
		if (!pause()) {
			return fallback(task, first);
		}
		ArticleSummaryResult second = attempt(task);
		if (usable(second)) {
			return second;
		}
		return fallback(task, second == null ? first : second);
	}

	private ArticleSummaryResult attempt(BurstTask task) {
		try {
			ArticleSummaryResult measured = articleSummaryPort.summarizeMeasured(
					task.wiki(), task.title(), task.editCount(), List.of(), "");
			if (measured == null || measured.text() == null || measured.text().isBlank()) {
				long elapsed = measured == null ? 0L : measured.totalElapsedMs();
				return new ArticleSummaryResult("", elapsed);
			}
			return new ArticleSummaryResult(measured.text().strip(), measured.totalElapsedMs());
		}
		catch (RuntimeException ex) {
			log.warn("속보 요약을 만들지 못했습니다. title={}", task.title(), ex);
			return null;
		}
	}

	private static ArticleSummaryResult fallback(BurstTask task, ArticleSummaryResult failed) {
		long elapsed = failed == null ? 0L : failed.totalElapsedMs();
		return new ArticleSummaryResult(task.stats(), elapsed);
	}

	private static boolean usable(ArticleSummaryResult result) {
		return result != null && result.text() != null && !result.text().isBlank();
	}

	private static boolean pause() {
		try {
			Thread.sleep(1_000L);
			return true;
		}
		catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
			return false;
		}
	}

}
