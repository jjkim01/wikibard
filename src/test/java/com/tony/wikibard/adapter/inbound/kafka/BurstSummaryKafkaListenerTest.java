package com.tony.wikibard.adapter.inbound.kafka;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import com.tony.wikibard.core.model.BurstAlert;
import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.port.in.BurstSummaryUseCase;
import com.tony.wikibard.core.port.out.ArticleSummaryPort;
import com.tony.wikibard.core.port.out.ArticleSummaryResult;
import com.tony.wikibard.core.port.out.BurstNotificationPort;
import com.tony.wikibard.core.port.out.SummaryUnavailableException;
import com.tony.wikibard.core.service.BurstSummaryService;
import com.tony.wikibard.support.InMemoryBurstTaskOutboxAdapter;
import com.tony.wikibard.support.InMemoryRateLimitAdapter;
import com.tony.wikibard.support.RecordingBurstHistoryPort;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BurstSummaryKafkaListenerTest {

	private final JsonMapper json = JsonMapper.builder().build();

	private SimpleMeterRegistry registry;

	@Test
	void updatesTheCardWhenTheModelReturnsTwoLines() throws Exception {
		List<String> updates = new ArrayList<>();
		List<Long> elapsed = new ArrayList<>();
		List<String> statuses = new ArrayList<>();
		BurstSummaryKafkaListener consumer = consumer(
				(wiki, title, editCount) -> new ArticleSummaryResult("원인\n전말", 5L),
				(wiki, title, summary, elapsedMs) -> {
					updates.add(summary);
					elapsed.add(elapsedMs);
				},
				statuses);

		consumer.consume(json.writeValueAsString(task()));

		assertEquals(List.of("PROCESSING"), statuses);
		assertEquals(List.of("원인\n전말"), updates);
		assertEquals(1, elapsed.size());
		assertTrue(elapsed.get(0) >= 0L);
		assertEquals(1d, outcome(WikibardMeters.AI));
	}

	@Test
	void readsATaskQueuedBeforeBurstIdsExisted() {
		List<String> updates = new ArrayList<>();
		BurstSummaryKafkaListener consumer = consumer(
				(wiki, title, editCount) -> new ArticleSummaryResult("원인\n전말", 5L),
				(wiki, title, summary, elapsedMs) -> updates.add(summary),
				new ArrayList<>());

		consumer.consume("{\"wiki\":\"enwiki\",\"title\":\"Wikibard\",\"editCount\":3,\"stats\":\"통계\",\"triggeredAt\":1700000000000}");

		assertEquals(List.of("원인\n전말"), updates);
	}

	@Test
	void fallsBackToStatsImmediatelyWhenTheModelReturnsNothing() throws Exception {
		List<String> updates = new ArrayList<>();
		List<Integer> calls = new ArrayList<>();
		BurstSummaryKafkaListener consumer = consumer(
				(wiki, title, editCount) -> {
					calls.add(1);
					return new ArticleSummaryResult("", 0L);
				},
				(wiki, title, summary, elapsedMs) -> updates.add(summary),
				new ArrayList<>());

		consumer.consume(json.writeValueAsString(task()));

		assertEquals(1, calls.size());
		assertEquals(List.of("최근 10분 3회 · 사람 3 · 고유 편집자 2"), updates);
		assertEquals(1d, outcome(WikibardMeters.STATS_EMPTY));
	}

	@Test
	void rethrowsWhenTheSummaryIsUnavailable() throws Exception {
		List<String> updates = new ArrayList<>();
		BurstSummaryKafkaListener consumer = consumer(
				(wiki, title, editCount) -> {
					throw new SummaryUnavailableException(new IllegalStateException("timeout"));
				},
				(wiki, title, summary, elapsedMs) -> updates.add(summary),
				new ArrayList<>());
		String payload = json.writeValueAsString(task());

		assertThrows(SummaryUnavailableException.class, () -> consumer.consume(payload));
		assertTrue(updates.isEmpty());
		assertEquals(0d, outcomeSum());
	}

	@Test
	void rethrowsOnMalformedPayload() {
		BurstSummaryKafkaListener consumer = consumer(
				(wiki, title, editCount) -> new ArticleSummaryResult("원인\n전말", 5L),
				(wiki, title, summary, elapsedMs) -> {
				},
				new ArrayList<>());

		assertThrows(JacksonException.class, () -> consumer.consume("not-json"));
		consumer.giveUp("not-json");
		assertEquals(0d, outcomeSum());
	}

	@Test
	void rejectsANullPayload() {
		BurstSummaryKafkaListener consumer = consumer(
				(wiki, title, editCount) -> new ArticleSummaryResult("원인\n전말", 5L),
				(wiki, title, summary, elapsedMs) -> {
				},
				new ArrayList<>());

		assertThrows(InvalidKafkaPayloadException.class, () -> consumer.consume("null"));
	}

	@Test
	void giveUpReplacesTheCardWithStats() throws Exception {
		List<String> updates = new ArrayList<>();
		List<Long> elapsed = new ArrayList<>();
		BurstSummaryKafkaListener consumer = consumer(
				(wiki, title, editCount) -> new ArticleSummaryResult("원인\n전말", 5L),
				(wiki, title, summary, elapsedMs) -> {
					updates.add(summary);
					elapsed.add(elapsedMs);
				},
				new ArrayList<>());

		consumer.giveUp(json.writeValueAsString(task()));

		assertEquals(List.of("최근 10분 3회 · 사람 3 · 고유 편집자 2"), updates);
		assertEquals(List.of(0L), elapsed);
		assertEquals(1d, outcome(WikibardMeters.STATS_EXHAUSTED));
	}

	@Test
	void recordsDurationAndQueueWaitWhenTheSummarySucceeds() throws Exception {
		List<Long> elapsed = new ArrayList<>();
		BurstSummaryKafkaListener consumer = consumer(
				(wiki, title, editCount) -> new ArticleSummaryResult("원인\n전말", 5L),
				(wiki, title, summary, elapsedMs) -> elapsed.add(elapsedMs),
				new ArrayList<>());

		consumer.consume(json.writeValueAsString(task()));

		Timer duration = registry.timer(WikibardMeters.SUMMARY_DURATION);
		Timer wait = registry.timer(WikibardMeters.SUMMARY_QUEUE_WAIT);
		assertEquals(1L, duration.count());
		assertEquals(elapsed.get(0).doubleValue(), duration.totalTime(TimeUnit.MILLISECONDS), 0.0);
		assertEquals(1L, wait.count());
	}

	private BurstSummaryKafkaListener consumer(
			ArticleSummaryPort summaries,
			Update update,
			List<String> statuses) {
		BurstNotificationPort notifications = new BurstNotificationPort() {
			@Override
			public void sendBurst(BurstAlert alert) {
			}

			@Override
			public void updateSummary(String wiki, String title, String summary, long elapsedMs) {
				update.accept(wiki, title, summary, elapsedMs);
			}

			@Override
			public void updateStatus(String wiki, String title, String status) {
				statuses.add(status);
			}
		};
		registry = new SimpleMeterRegistry();
		BurstSummaryUseCase useCase = new BurstSummaryService(
				summaries, notifications, new InMemoryBurstTaskOutboxAdapter(),
				new RecordingBurstHistoryPort(), new InMemoryRateLimitAdapter(), Clock.systemUTC());
		return new BurstSummaryKafkaListener(json, useCase, Clock.systemUTC(), registry);
	}

	private double outcome(String result) {
		Counter counter = registry.find(WikibardMeters.SUMMARY_OUTCOME).tag(WikibardMeters.TAG_RESULT, result).counter();
		return counter == null ? 0d : counter.count();
	}

	private double outcomeSum() {
		return outcome(WikibardMeters.AI)
				+ outcome(WikibardMeters.STATS_EMPTY)
				+ outcome(WikibardMeters.STATS_EXHAUSTED)
				+ outcome(WikibardMeters.STATS_PUBLISH_FAILED);
	}

	private static BurstTask task() {
		return new BurstTask("enwiki", "Wikibard", 3, "최근 10분 3회 · 사람 3 · 고유 편집자 2", 1_700_000_000_000L, null);
	}

	@FunctionalInterface
	private interface Update {
		void accept(String wiki, String title, String summary, long elapsedMs);
	}

}
