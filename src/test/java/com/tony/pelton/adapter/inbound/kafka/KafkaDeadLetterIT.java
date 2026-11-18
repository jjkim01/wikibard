package com.tony.pelton.adapter.inbound.kafka;

import com.tony.pelton.adapter.shared.PeltonMeters;
import com.tony.pelton.core.model.BurstHistory;
import com.tony.pelton.core.model.BurstLevel;
import com.tony.pelton.core.model.BurstTask;
import com.tony.pelton.core.model.SummaryOutcome;
import com.tony.pelton.core.model.SummaryStatus;
import com.tony.pelton.core.port.out.ArticleSummaryPort;
import com.tony.pelton.core.port.out.ArticleSummaryResult;
import com.tony.pelton.core.port.out.BurstHistoryPort;
import com.tony.pelton.core.port.out.BurstNotificationPort;
import com.tony.pelton.core.port.out.BurstTaskPublishPort;
import com.tony.pelton.core.port.out.SummaryUnavailableException;
import com.tony.pelton.support.BurstHistoryAwait;
import com.tony.pelton.support.PostgresContainerConfiguration;
import com.tony.pelton.support.TestcontainersConfiguration;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SpringBootTest
@ActiveProfiles("test")
@Import({TestcontainersConfiguration.class, PostgresContainerConfiguration.class})
@Tag("integration")
class KafkaDeadLetterIT {

	private static final String RECENT_CHANGE_TOPIC = "wiki-recentchange";

	private static final String BURST_SUMMARY_TOPIC = "wiki-burst-summary";

	private static final String RECENT_CHANGE_DLT = RECENT_CHANGE_TOPIC + ".DLT";

	private static final String BURST_SUMMARY_DLT = BURST_SUMMARY_TOPIC + ".DLT";

	private static final String STATS = "최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1";

	@MockitoBean
	private ArticleSummaryPort articleSummaryPort;

	@MockitoBean
	private BurstNotificationPort notificationPort;

	@Autowired
	private BurstTaskPublishPort burstTaskPublishPort;

	@Autowired
	private BurstHistoryPort burstHistoryPort;

	@Autowired
	private Clock clock;

	@Autowired
	private KafkaTemplate<String, String> kafkaTemplate;

	@Autowired
	private ConsumerFactory<String, String> consumerFactory;

	@Autowired
	private KafkaAdmin kafkaAdmin;

	@Autowired
	private MeterRegistry meterRegistry;

	@Test
	void sendsAMalformedSummaryTaskStraightToTheDlt() throws Exception {
		String key = "enwiki:Malformed-" + UUID.randomUUID();
		double dltBefore = count(PeltonMeters.KAFKA_DLT, BURST_SUMMARY_TOPIC);
		double outcomeBefore = outcomeSum();
		kafkaTemplate.send(BURST_SUMMARY_TOPIC, key, "not-json").get(10, TimeUnit.SECONDS);

		ConsumerRecord<String, String> dead = pollForKey(BURST_SUMMARY_DLT, key);
		assertNotNull(dead);
		String cause = headerText(dead, KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN);
		assertNotNull(cause, headerText(dead, KafkaHeaders.DLT_EXCEPTION_FQCN));
		assertTrue(cause.contains("tools.jackson"), cause);
		verify(articleSummaryPort, never()).summarize(any(), any(), anyLong());
		awaitCount(PeltonMeters.KAFKA_DLT, BURST_SUMMARY_TOPIC, dltBefore + 1d);
		assertEquals(0d, outcomeSum() - outcomeBefore);
	}

	@Test
	void retriesThenDeadLettersAndMovesOn() throws Exception {
		String broken = "Broken-" + UUID.randomUUID();
		String healthy = "Healthy-" + UUID.randomUUID();
		when(articleSummaryPort.summarize(eq("enwiki"), eq(broken), anyLong()))
				.thenThrow(new SummaryUnavailableException(new IllegalStateException("timeout")));
		when(articleSummaryPort.summarize(eq("enwiki"), eq(healthy), anyLong()))
				.thenReturn(new ArticleSummaryResult("원인\n전말", 1200L));
		double dltBefore = count(PeltonMeters.KAFKA_DLT, BURST_SUMMARY_TOPIC);
		double exhaustedBefore = outcome(PeltonMeters.STATS_EXHAUSTED);
		double aiBefore = outcome(PeltonMeters.AI);
		double failuresBefore = count(PeltonMeters.KAFKA_DELIVERY_FAILURES, BURST_SUMMARY_TOPIC);

		UUID brokenId = UUID.randomUUID();
		UUID healthyId = UUID.randomUUID();
		burstHistoryPort.recordDetected(detected(brokenId, broken));
		burstHistoryPort.recordDetected(detected(healthyId, healthy));

		burstTaskPublishPort.publish(new BurstTask("enwiki", broken, 3L, STATS, clock.millis(), brokenId));
		burstTaskPublishPort.publish(new BurstTask("enwiki", healthy, 3L, STATS, clock.millis(), healthyId));

		verify(articleSummaryPort, timeout(30_000).times(2))
				.summarize(eq("enwiki"), eq(broken), anyLong());
		ConsumerRecord<String, String> dead = pollForKey(BURST_SUMMARY_DLT, "enwiki:" + broken);
		assertNotNull(dead);
		long originalOffset = headerLong(dead, KafkaHeaders.DLT_ORIGINAL_OFFSET);
		verify(notificationPort, timeout(30_000)).updateSummary(eq("enwiki"), eq(broken), eq(STATS), eq(0L));
		verify(notificationPort, timeout(30_000)).updateSummary(eq("enwiki"), eq(healthy), eq("원인\n전말"), anyLong());
		verify(articleSummaryPort, times(2)).summarize(eq("enwiki"), eq(broken), anyLong());
		verify(notificationPort, times(1)).updateSummary(eq("enwiki"), eq(broken), eq(STATS), eq(0L));
		assertTrue(awaitCommittedOffset(originalOffset + 1L));
		awaitCount(PeltonMeters.KAFKA_DLT, BURST_SUMMARY_TOPIC, dltBefore + 1d);
		awaitOutcome(PeltonMeters.STATS_EXHAUSTED, exhaustedBefore + 1d);
		awaitOutcome(PeltonMeters.AI, aiBefore + 1d);
		awaitAtLeast(PeltonMeters.KAFKA_DELIVERY_FAILURES, BURST_SUMMARY_TOPIC, failuresBefore + 2d);

		BurstHistory exhausted = BurstHistoryAwait.awaitStatus(burstHistoryPort, brokenId, SummaryStatus.FALLBACK);
		assertEquals(SummaryOutcome.STATS_EXHAUSTED, exhausted.summaryOutcome());
		assertEquals(2, exhausted.summaryAttempts());
		BurstHistory completed = BurstHistoryAwait.awaitStatus(burstHistoryPort, healthyId, SummaryStatus.COMPLETED);
		assertEquals(SummaryOutcome.AI, completed.summaryOutcome());
		assertEquals("원인\n전말", completed.summary());
		assertEquals(1, completed.summaryAttempts());
	}

	@Test
	void sendsAMalformedRecentChangeToItsDlt() throws Exception {
		String key = "recent-" + UUID.randomUUID();
		double dltBefore = count(PeltonMeters.KAFKA_DLT, RECENT_CHANGE_TOPIC);
		int partition = kafkaTemplate.send(RECENT_CHANGE_TOPIC, key, "not-json")
				.get(10, TimeUnit.SECONDS)
				.getRecordMetadata()
				.partition();

		ConsumerRecord<String, String> dead = pollForKey(RECENT_CHANGE_DLT, key);
		assertNotNull(dead);
		assertTrue(dead.partition() == partition);
		awaitCount(PeltonMeters.KAFKA_DLT, RECENT_CHANGE_TOPIC, dltBefore + 1d);
	}

	private BurstHistory detected(UUID id, String title) {
		return BurstHistory.detected(id, "enwiki", title, BurstLevel.LOCAL, 3L, 3L, 2L, 1L, clock.instant());
	}

	private ConsumerRecord<String, String> pollForKey(String topic, String key) {
		long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
		try (Consumer<String, String> consumer = consumerFactory.createConsumer("dlt-it-" + UUID.randomUUID(), "dlt")) {
			consumer.subscribe(List.of(topic));
			while (System.nanoTime() < deadline) {
				ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
				for (ConsumerRecord<String, String> record : records) {
					if (key.equals(record.key())) {
						return record;
					}
				}
			}
		}
		return null;
	}

	private boolean awaitCommittedOffset(long minimum) throws Exception {
		long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
		TopicPartition partition = new TopicPartition(BURST_SUMMARY_TOPIC, 0);
		try (AdminClient admin = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
			while (System.nanoTime() < deadline) {
				Map<TopicPartition, OffsetAndMetadata> offsets = admin
						.listConsumerGroupOffsets("pelton-burst-summary-group")
						.partitionsToOffsetAndMetadata()
						.get(5, TimeUnit.SECONDS);
				OffsetAndMetadata committed = offsets.get(partition);
				if (committed != null && committed.offset() >= minimum) {
					return true;
				}
				Thread.sleep(200);
			}
		}
		return false;
	}

	private static String headerText(ConsumerRecord<?, ?> record, String name) {
		Header header = record.headers().lastHeader(name);
		if (header == null || header.value() == null) {
			return null;
		}
		return new String(header.value(), StandardCharsets.UTF_8);
	}

	private static long headerLong(ConsumerRecord<?, ?> record, String name) {
		Header header = record.headers().lastHeader(name);
		assertNotNull(header);
		return ByteBuffer.wrap(header.value()).getLong();
	}

	private double count(String name, String topic) {
		Counter counter = meterRegistry.find(name).tag(PeltonMeters.TAG_TOPIC, topic).counter();
		return counter == null ? 0d : counter.count();
	}

	private double outcome(String result) {
		Counter counter = meterRegistry.find(PeltonMeters.SUMMARY_OUTCOME).tag(PeltonMeters.TAG_RESULT, result).counter();
		return counter == null ? 0d : counter.count();
	}

	private double outcomeSum() {
		return outcome(PeltonMeters.AI)
				+ outcome(PeltonMeters.STATS_EMPTY)
				+ outcome(PeltonMeters.STATS_EXHAUSTED)
				+ outcome(PeltonMeters.STATS_PUBLISH_FAILED);
	}

	private void awaitCount(String name, String topic, double expected) throws InterruptedException {
		awaitAtLeast(name, topic, expected);
		assertEquals(expected, count(name, topic));
	}

	private void awaitOutcome(String result, double expected) throws InterruptedException {
		long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
		while (outcome(result) < expected && System.nanoTime() < deadline) {
			Thread.sleep(200);
		}
		assertEquals(expected, outcome(result));
	}

	private double awaitAtLeast(String name, String topic, double minimum) throws InterruptedException {
		long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
		double current = count(name, topic);
		while (current < minimum && System.nanoTime() < deadline) {
			Thread.sleep(200);
			current = count(name, topic);
		}
		assertTrue(current >= minimum, name + "=" + current + " minimum=" + minimum);
		return current;
	}

}
