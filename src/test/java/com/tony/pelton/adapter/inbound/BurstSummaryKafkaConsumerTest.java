package com.tony.pelton.adapter.inbound;

import com.tony.pelton.core.model.BurstTask;
import com.tony.pelton.core.port.out.ArticleSummaryPort;
import com.tony.pelton.core.port.out.NotificationPort;
import com.tony.pelton.core.port.out.SummaryUnavailableException;
import org.junit.jupiter.api.Test;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BurstSummaryKafkaConsumerTest {

	private final JsonMapper json = JsonMapper.builder().build();

	@Test
	void updatesTheCardWhenTheModelReturnsTwoLines() throws Exception {
		List<String> updates = new ArrayList<>();
		List<Long> elapsed = new ArrayList<>();
		List<String> statuses = new ArrayList<>();
		BurstSummaryKafkaConsumer consumer = consumer(
				(wiki, title, editCount, recentComments, cumulativeDiffText) -> "원인\n전말",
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
	}

	@Test
	void fallsBackToStatsImmediatelyWhenTheModelReturnsNothing() throws Exception {
		List<String> updates = new ArrayList<>();
		List<Integer> calls = new ArrayList<>();
		BurstSummaryKafkaConsumer consumer = consumer(
				(wiki, title, editCount, recentComments, cumulativeDiffText) -> {
					calls.add(1);
					return "";
				},
				(wiki, title, summary, elapsedMs) -> updates.add(summary),
				new ArrayList<>());

		consumer.consume(json.writeValueAsString(task()));

		assertEquals(1, calls.size());
		assertEquals(List.of("최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1"), updates);
	}

	@Test
	void rethrowsWhenTheSummaryIsUnavailable() throws Exception {
		List<String> updates = new ArrayList<>();
		BurstSummaryKafkaConsumer consumer = consumer(
				(wiki, title, editCount, recentComments, cumulativeDiffText) -> {
					throw new SummaryUnavailableException(new IllegalStateException("timeout"));
				},
				(wiki, title, summary, elapsedMs) -> updates.add(summary),
				new ArrayList<>());
		String payload = json.writeValueAsString(task());

		assertThrows(SummaryUnavailableException.class, () -> consumer.consume(payload));
		assertTrue(updates.isEmpty());
	}

	@Test
	void rethrowsOnMalformedPayload() {
		BurstSummaryKafkaConsumer consumer = consumer(
				(wiki, title, editCount, recentComments, cumulativeDiffText) -> "원인\n전말",
				(wiki, title, summary, elapsedMs) -> {
				},
				new ArrayList<>());

		assertThrows(JacksonException.class, () -> consumer.consume("not-json"));
	}

	@Test
	void rejectsANullPayload() {
		BurstSummaryKafkaConsumer consumer = consumer(
				(wiki, title, editCount, recentComments, cumulativeDiffText) -> "원인\n전말",
				(wiki, title, summary, elapsedMs) -> {
				},
				new ArrayList<>());

		assertThrows(InvalidKafkaPayloadException.class, () -> consumer.consume("null"));
	}

	@Test
	void giveUpReplacesTheCardWithStats() throws Exception {
		List<String> updates = new ArrayList<>();
		List<Long> elapsed = new ArrayList<>();
		BurstSummaryKafkaConsumer consumer = consumer(
				(wiki, title, editCount, recentComments, cumulativeDiffText) -> "원인\n전말",
				(wiki, title, summary, elapsedMs) -> {
					updates.add(summary);
					elapsed.add(elapsedMs);
				},
				new ArrayList<>());

		consumer.giveUp(json.writeValueAsString(task()));

		assertEquals(List.of("최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1"), updates);
		assertEquals(List.of(0L), elapsed);
	}

	private BurstSummaryKafkaConsumer consumer(
			ArticleSummaryPort summaries,
			Update update,
			List<String> statuses) {
		NotificationPort notifications = new NotificationPort() {
			@Override
			public void send(String message) {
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
		return new BurstSummaryKafkaConsumer(json, summaries, notifications, Clock.systemUTC());
	}

	private static BurstTask task() {
		return new BurstTask("enwiki", "Pelton", 3, "최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1", 1_700_000_000_000L);
	}

	@FunctionalInterface
	private interface Update {
		void accept(String wiki, String title, String summary, long elapsedMs);
	}

}
