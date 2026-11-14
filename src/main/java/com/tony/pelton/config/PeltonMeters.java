package com.tony.pelton.config;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.time.Duration;
import java.util.List;

/**
 * 지표 이름과 허용된 태그 값. 조합은 시작 시 0으로 등록한다.
 */
public final class PeltonMeters {

	public static final String SUMMARY_OUTCOME = "pelton.summary.outcome";

	public static final String SUMMARY_DURATION = "pelton.summary.duration";

	public static final String SUMMARY_QUEUE_WAIT = "pelton.summary.queue.wait";

	public static final String KAFKA_DELIVERY_FAILURES = "pelton.kafka.delivery.failures";

	public static final String KAFKA_DLT = "pelton.kafka.dlt";

	public static final String TAG_RESULT = "result";

	public static final String TAG_TOPIC = "topic";

	public static final String AI = "ai";

	public static final String STATS_EMPTY = "stats_empty";

	public static final String STATS_EXHAUSTED = "stats_exhausted";

	public static final String STATS_PUBLISH_FAILED = "stats_publish_failed";

	private static final List<String> OUTCOMES = List.of(AI, STATS_EMPTY, STATS_EXHAUSTED, STATS_PUBLISH_FAILED);

	private static final List<String> TOPICS = List.of(
			KafkaConfig.WIKI_RECENTCHANGE_TOPIC,
			KafkaConfig.BURST_SUMMARY_TOPIC);

	private PeltonMeters() {
	}

	public static void register(MeterRegistry registry) {
		for (String result : OUTCOMES) {
			Counter.builder(SUMMARY_OUTCOME).tag(TAG_RESULT, result).register(registry);
		}
		Timer.builder(SUMMARY_DURATION).register(registry);
		Timer.builder(SUMMARY_QUEUE_WAIT).register(registry);
		for (String topic : TOPICS) {
			Counter.builder(KAFKA_DELIVERY_FAILURES).tag(TAG_TOPIC, topic).register(registry);
			Counter.builder(KAFKA_DLT).tag(TAG_TOPIC, topic).register(registry);
		}
	}

	public static void outcome(MeterRegistry registry, String result) {
		if (!OUTCOMES.contains(result)) {
			return;
		}
		registry.counter(SUMMARY_OUTCOME, TAG_RESULT, result).increment();
	}

	public static void recordSummaryDuration(MeterRegistry registry, long elapsedMs) {
		registry.timer(SUMMARY_DURATION).record(Duration.ofMillis(Math.max(0L, elapsedMs)));
	}

	public static void recordQueueWait(MeterRegistry registry, long waitMs) {
		registry.timer(SUMMARY_QUEUE_WAIT).record(Duration.ofMillis(Math.max(0L, waitMs)));
	}

	public static void deliveryFailure(MeterRegistry registry, String topic) {
		incrementKnownTopic(registry, KAFKA_DELIVERY_FAILURES, topic);
	}

	public static void dlt(MeterRegistry registry, String topic) {
		incrementKnownTopic(registry, KAFKA_DLT, topic);
	}

	private static void incrementKnownTopic(MeterRegistry registry, String name, String topic) {
		if (!TOPICS.contains(topic)) {
			return;
		}
		registry.counter(name, TAG_TOPIC, topic).increment();
	}

}
