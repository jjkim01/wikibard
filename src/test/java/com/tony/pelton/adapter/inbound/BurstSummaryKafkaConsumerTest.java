package com.tony.pelton.adapter.inbound;

import com.tony.pelton.core.model.BurstTask;
import com.tony.pelton.core.port.out.NotificationPort;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BurstSummaryKafkaConsumerTest {

	private final JsonMapper json = JsonMapper.builder().build();

	@Test
	void updatesTheCardWhenTheModelReturnsTwoLines() throws Exception {
		List<String> updates = new ArrayList<>();
		List<Long> elapsed = new ArrayList<>();
		BurstSummaryKafkaConsumer consumer = consumer(
				(wiki, title, editCount, recentComments, cumulativeDiffText) -> "원인\n전말",
				(wiki, title, summary, elapsedMs) -> {
					updates.add(summary);
					elapsed.add(elapsedMs);
				});

		consumer.consume(json.writeValueAsString(task()));

		assertEquals(List.of("원인\n전말"), updates);
		assertEquals(1, elapsed.size());
		assertTrue(elapsed.get(0) >= 0L);
	}

	@Test
	void fallsBackToStatsWhenTheModelReturnsNothing() throws Exception {
		List<String> updates = new ArrayList<>();
		BurstSummaryKafkaConsumer consumer = consumer(
				(wiki, title, editCount, recentComments, cumulativeDiffText) -> "",
				(wiki, title, summary, elapsedMs) -> updates.add(summary));

		consumer.consume(json.writeValueAsString(task()));

		assertEquals(List.of("최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1"), updates);
	}

	private BurstSummaryKafkaConsumer consumer(
			com.tony.pelton.core.port.out.ArticleSummaryPort summaries,
			Update update) {
		NotificationPort notifications = new NotificationPort() {
			@Override
			public void send(String message) {
			}

			@Override
			public void updateSummary(String wiki, String title, String summary, long elapsedMs) {
				update.accept(wiki, title, summary, elapsedMs);
			}
		};
		return new BurstSummaryKafkaConsumer(json, summaries, notifications);
	}

	private static BurstTask task() {
		return new BurstTask("enwiki", "Pelton", 3, "최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1", System.currentTimeMillis());
	}

	@FunctionalInterface
	private interface Update {
		void accept(String wiki, String title, String summary, long elapsedMs);
	}

}
