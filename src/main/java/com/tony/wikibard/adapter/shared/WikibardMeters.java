package com.tony.wikibard.adapter.shared;

import com.tony.wikibard.core.model.SummaryOutcome;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.time.Duration;
import java.util.List;

/**
 * 지표 이름과 허용된 태그 값. 조합은 시작 시 0으로 등록한다.
 */
public final class WikibardMeters {

	public static final String SUMMARY_OUTCOME = "wikibard.summary.outcome";

	public static final String SUMMARY_DURATION = "wikibard.summary.duration";

	public static final String SUMMARY_QUEUE_WAIT = "wikibard.summary.queue.wait";

	public static final String SUMMARY_REJECTED = "wikibard.summary.rejected";

	public static final String KAFKA_DELIVERY_FAILURES = "wikibard.kafka.delivery.failures";

	public static final String KAFKA_DLT = "wikibard.kafka.dlt";

	public static final String INGEST_EVENTS = "wikibard.ingest.events";

	public static final String INGEST_PUBLISH_FAILURES = "wikibard.ingest.publish.failures";

	public static final String INGEST_SSE_CONNECTIONS = "wikibard.ingest.sse.connections";

	public static final String CONSUME_EVENTS = "wikibard.consume.events";

	public static final String HISTORY_WRITE_FAILURES = "wikibard.history.write.failures";

	public static final String OUTBOX_RELAYED = "wikibard.outbox.relayed";

	public static final String OUTBOX_RELAY_FAILURES = "wikibard.outbox.relay.failures";

	public static final String REDIS_FAILURES = "wikibard.redis.failures";

	public static final String TAG_RESULT = "result";

	public static final String TAG_TOPIC = "topic";

	public static final String TAG_OPERATION = "operation";

	public static final String TAG_REASON = "reason";

	public static final String AI = SummaryOutcome.AI.value();

	public static final String STATS_EMPTY = SummaryOutcome.STATS_EMPTY.value();

	public static final String STATS_EXHAUSTED = SummaryOutcome.STATS_EXHAUSTED.value();

	public static final String STATS_PUBLISH_FAILED = SummaryOutcome.STATS_PUBLISH_FAILED.value();

	public static final String PUBLISHED = "published";

	public static final String FILTERED = "filtered";

	public static final String PARSE_FAILED = "parse_failed";

	public static final String ARTICLE = "article";

	public static final String SKIPPED = "skipped";

	public static final String RECORD_DETECTED = "record_detected";

	public static final String RECORD_PROCESSING = "record_processing";

	public static final String RECORD_SUMMARY = "record_summary";

	public static final String OUTBOX_SAVE = "outbox_save";

	public static final String RECORD_RETRY = "record_retry";

	public static final String WINDOW_OBSERVE = "window_observe";

	public static final String COOLDOWN_ACQUIRE = "cooldown_acquire";

	public static final String REJECT_URL = "url";

	public static final String REJECT_REFUSAL = "refusal";

	public static final String REJECT_ROLE_LEAK = "role_leak";

	public static final String REJECT_PROMPT_LEAK = "prompt_leak";

	public static final String REJECT_NOT_KOREAN = "not_korean";

	public static final String REJECT_TOO_LONG = "too_long";

	public static final String REJECT_ECHO = "echo";

	private static final List<String> OUTCOMES = List.of(AI, STATS_EMPTY, STATS_EXHAUSTED, STATS_PUBLISH_FAILED);

	private static final List<String> REJECT_REASONS = List.of(REJECT_URL, REJECT_REFUSAL, REJECT_ROLE_LEAK,
			REJECT_PROMPT_LEAK, REJECT_NOT_KOREAN, REJECT_TOO_LONG, REJECT_ECHO);

	private static final List<String> INGEST_RESULTS = List.of(PUBLISHED, FILTERED, PARSE_FAILED);

	private static final List<String> CONSUME_RESULTS = List.of(ARTICLE, SKIPPED);

	private static final List<String> HISTORY_OPERATIONS = List.of(RECORD_DETECTED, RECORD_PROCESSING, RECORD_SUMMARY, OUTBOX_SAVE, RECORD_RETRY);

	private static final List<String> REDIS_OPERATIONS = List.of(WINDOW_OBSERVE, COOLDOWN_ACQUIRE);

	private WikibardMeters() {
	}

	public static void register(MeterRegistry registry, List<String> topics) {
		for (String result : OUTCOMES) {
			Counter.builder(SUMMARY_OUTCOME).tag(TAG_RESULT, result).register(registry);
		}
		for (String reason : REJECT_REASONS) {
			Counter.builder(SUMMARY_REJECTED).tag(TAG_REASON, reason).register(registry);
		}
		Timer.builder(SUMMARY_DURATION).register(registry);
		Timer.builder(SUMMARY_QUEUE_WAIT).register(registry);
		Counter.builder(INGEST_PUBLISH_FAILURES).register(registry);
		Counter.builder(INGEST_SSE_CONNECTIONS).register(registry);
		for (String result : INGEST_RESULTS) {
			Counter.builder(INGEST_EVENTS).tag(TAG_RESULT, result).register(registry);
		}
		for (String result : CONSUME_RESULTS) {
			Counter.builder(CONSUME_EVENTS).tag(TAG_RESULT, result).register(registry);
		}
		for (String operation : HISTORY_OPERATIONS) {
			Counter.builder(HISTORY_WRITE_FAILURES).tag(TAG_OPERATION, operation).register(registry);
		}
		for (String operation : REDIS_OPERATIONS) {
			Counter.builder(REDIS_FAILURES).tag(TAG_OPERATION, operation).register(registry);
		}
		Counter.builder(OUTBOX_RELAYED).register(registry);
		Counter.builder(OUTBOX_RELAY_FAILURES).register(registry);
		for (String topic : topics) {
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

	public static void summaryRejected(MeterRegistry registry, String reason) {
		if (!REJECT_REASONS.contains(reason)) {
			return;
		}
		registry.counter(SUMMARY_REJECTED, TAG_REASON, reason).increment();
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

	public static void ingest(MeterRegistry registry, String result) {
		if (!INGEST_RESULTS.contains(result)) {
			return;
		}
		registry.counter(INGEST_EVENTS, TAG_RESULT, result).increment();
	}

	public static void ingestPublishFailure(MeterRegistry registry) {
		registry.counter(INGEST_PUBLISH_FAILURES).increment();
	}

	public static void sseConnection(MeterRegistry registry) {
		registry.counter(INGEST_SSE_CONNECTIONS).increment();
	}

	public static void consume(MeterRegistry registry, String result) {
		if (!CONSUME_RESULTS.contains(result)) {
			return;
		}
		registry.counter(CONSUME_EVENTS, TAG_RESULT, result).increment();
	}

	public static void historyWriteFailure(MeterRegistry registry, String operation) {
		if (!HISTORY_OPERATIONS.contains(operation)) {
			return;
		}
		registry.counter(HISTORY_WRITE_FAILURES, TAG_OPERATION, operation).increment();
	}

	public static void redisFailure(MeterRegistry registry, String operation) {
		if (!REDIS_OPERATIONS.contains(operation)) {
			return;
		}
		registry.counter(REDIS_FAILURES, TAG_OPERATION, operation).increment();
	}

	public static void outboxRelayed(MeterRegistry registry, int count) {
		registry.counter(OUTBOX_RELAYED).increment(count);
	}

	public static void outboxRelayFailure(MeterRegistry registry) {
		registry.counter(OUTBOX_RELAY_FAILURES).increment();
	}

	private static void incrementKnownTopic(MeterRegistry registry, String name, String topic) {
		Counter registered = registry.find(name).tag(TAG_TOPIC, topic).counter();
		if (registered != null) {
			registered.increment();
		}
	}

}
