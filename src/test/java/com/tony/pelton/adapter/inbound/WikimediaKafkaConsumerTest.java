package com.tony.pelton.adapter.inbound;

import com.tony.pelton.adapter.outbound.sse.SoundscapeSseBroadcaster;
import com.tony.pelton.core.model.WikimediaChangeEvent;
import org.junit.jupiter.api.Test;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class WikimediaKafkaConsumerTest {

	private final JsonMapper json = JsonMapper.builder().build();

	@Test
	void rethrowsWhenThePayloadIsMalformed() {
		AtomicInteger calls = new AtomicInteger();
		WikimediaKafkaConsumer consumer = consumer(calls);

		assertThrows(JacksonException.class, () -> consumer.consume("not-json"));
		assertEquals(0, calls.get());
	}

	@Test
	void ignoresEventsThatAreNotArticleEdits() throws Exception {
		AtomicInteger calls = new AtomicInteger();
		WikimediaKafkaConsumer consumer = consumer(calls);
		WikimediaChangeEvent talk = new WikimediaChangeEvent(
				"1",
				"enwiki",
				"Talk:Pelton",
				"editor",
				false,
				Instant.parse("2026-11-14T00:00:00Z"),
				"요약",
				1,
				"edit",
				"https://example.org/wiki/Talk:Pelton");

		consumer.consume(json.writeValueAsString(talk));

		assertEquals(0, calls.get());
	}

	private WikimediaKafkaConsumer consumer(AtomicInteger calls) {
		return new WikimediaKafkaConsumer(
				event -> calls.incrementAndGet(),
				new SoundscapeSseBroadcaster(json),
				json);
	}

}
