package com.tony.wikibard.adapter.inbound.kafka;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import com.tony.wikibard.core.model.ArticleEdit;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class WikimediaEditKafkaListenerTest {

	private final JsonMapper json = JsonMapper.builder().build();

	private SimpleMeterRegistry registry;

	@Test
	void rethrowsWhenThePayloadIsMalformed() {
		AtomicInteger calls = new AtomicInteger();
		WikimediaEditKafkaListener consumer = consumer(calls);

		assertThrows(JacksonException.class, () -> consumer.consume("not-json"));
		assertEquals(0, calls.get());
	}

	@Test
	void ignoresEventsThatAreNotArticleEdits() throws Exception {
		AtomicInteger calls = new AtomicInteger();
		WikimediaEditKafkaListener consumer = consumer(calls);
		ArticleEdit talk = new ArticleEdit(
				"1",
				"enwiki",
				"Talk:Wikibard",
				"editor",
				false,
				Instant.parse("2026-11-14T00:00:00Z"),
				"요약",
				1,
				"edit",
				"https://example.org/wiki/Talk:Wikibard",
				null);

		consumer.consume(json.writeValueAsString(talk));

		assertEquals(0, calls.get());
		assertEquals(1d, registry.counter(WikibardMeters.CONSUME_EVENTS, WikibardMeters.TAG_RESULT, WikibardMeters.SKIPPED).count());
	}

	@Test
	void countsAnArticleEditAfterTheCoreAcceptsIt() throws Exception {
		AtomicInteger calls = new AtomicInteger();
		WikimediaEditKafkaListener consumer = consumer(calls);
		ArticleEdit article = new ArticleEdit(
				"1",
				"enwiki",
				"Wikibard",
				"editor",
				false,
				Instant.parse("2026-11-14T00:00:00Z"),
				"요약",
				0,
				"edit",
				"https://en.wikipedia.org/wiki/Wikibard",
				null);

		consumer.consume(json.writeValueAsString(article));

		assertEquals(1, calls.get());
		assertEquals(1d, registry.counter(WikibardMeters.CONSUME_EVENTS, WikibardMeters.TAG_RESULT, WikibardMeters.ARTICLE).count());
	}

	private WikimediaEditKafkaListener consumer(AtomicInteger calls) {
		registry = new SimpleMeterRegistry();
		return new WikimediaEditKafkaListener(
				event -> calls.incrementAndGet(),
				json,
				registry);
	}

}
