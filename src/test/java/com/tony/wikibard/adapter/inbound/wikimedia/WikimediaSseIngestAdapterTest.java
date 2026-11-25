package com.tony.wikibard.adapter.inbound.wikimedia;

import com.sun.net.httpserver.HttpServer;
import com.tony.wikibard.adapter.shared.WikibardMeters;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.util.retry.RetryBackoffSpec;
import tools.jackson.databind.json.JsonMapper;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class WikimediaSseIngestAdapterTest {

	@Test
	void recognizesWikipediaHosts() {
		assertTrue(WikimediaSseIngestAdapter.isWikipedia("en.wikipedia.org"));
		assertFalse(WikimediaSseIngestAdapter.isWikipedia("meta.wikimedia.org"));
		assertFalse(WikimediaSseIngestAdapter.isWikipedia("www.wikidata.org"));
		assertFalse(WikimediaSseIngestAdapter.isWikipedia("commons.wikimedia.org"));
		assertFalse(WikimediaSseIngestAdapter.isWikipedia("test.wikipedia.org"));
		assertFalse(WikimediaSseIngestAdapter.isWikipedia("test2.wikipedia.org"));
		assertFalse(WikimediaSseIngestAdapter.isWikipedia(null));
	}

	@Test
	void reconnectSpecUsesTransientErrors() {
		RetryBackoffSpec spec = WikimediaSseIngestAdapter.reconnectSpec();

		assertTrue(spec.isTransientErrors);
		assertEquals(Duration.ofSeconds(1), spec.minBackoff);
		assertEquals(Duration.ofMinutes(1), spec.maxBackoff);
		assertEquals(0.5d, spec.jitterFactor);
	}

	@Test
	void resumesWithTheLastEventId() throws Exception {
		AtomicInteger requests = new AtomicInteger();
		AtomicReference<String> resume = new AtomicReference<>();
		byte[] event = """
				id: ["x",0]
				data: {"wiki":"enwiki","title":"Wikibard","type":"edit","namespace":0,"server_name":"en.wikipedia.org"}

				""".getBytes(StandardCharsets.UTF_8);
		HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/stream", exchange -> {
			int count = requests.incrementAndGet();
			if (count >= 2) {
				resume.compareAndSet(null, String.valueOf(exchange.getRequestHeaders().getFirst("Last-Event-ID")));
			}
			exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
			exchange.sendResponseHeaders(200, event.length + 32);
			try (OutputStream output = exchange.getResponseBody()) {
				output.write(event);
				output.flush();
			}
		});
		server.start();
		@SuppressWarnings("unchecked")
		KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
		when(kafkaTemplate.send(anyString(), anyString(), anyString()))
				.thenReturn(CompletableFuture.completedFuture(null));
		int port = server.getAddress().getPort();
		SimpleMeterRegistry registry = new SimpleMeterRegistry();
		WikimediaSseIngestAdapter adapter = new WikimediaSseIngestAdapter(
				kafkaTemplate,
				JsonMapper.builder().build(),
				"http://127.0.0.1:" + port + "/stream",
				"wiki-recentchange",
				WebClient.create(),
				registry);
		try {
			adapter.run();
			long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
			while ((resume.get() == null || registry.counter(WikibardMeters.INGEST_SSE_CONNECTIONS).count() < 2d)
					&& System.nanoTime() < deadline) {
				Thread.sleep(50);
			}
			assertEquals("[\"x\",0]", resume.get(), "requests=" + requests.get());
			assertTrue(count(registry, WikibardMeters.INGEST_EVENTS, WikibardMeters.PUBLISHED) >= 1d);
			assertTrue(registry.counter(WikibardMeters.INGEST_SSE_CONNECTIONS).count() >= 2d);
		}
		finally {
			adapter.dispose();
			server.stop(0);
		}
	}

	@Test
	void doesNotPublishANonWikipediaEvent() throws Exception {
		AtomicInteger requests = new AtomicInteger();
		byte[] event = """
				id: ["meta",1]
				data: {"wiki":"metawiki","title":"Wikibard","type":"edit","namespace":0,"server_name":"meta.wikimedia.org"}

				""".getBytes(StandardCharsets.UTF_8);
		HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/stream", exchange -> {
			requests.incrementAndGet();
			exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
			exchange.sendResponseHeaders(200, event.length + 32);
			try (OutputStream output = exchange.getResponseBody()) {
				output.write(event);
				output.flush();
			}
		});
		server.start();
		@SuppressWarnings("unchecked")
		KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
		when(kafkaTemplate.send(anyString(), anyString(), anyString()))
				.thenReturn(CompletableFuture.completedFuture(null));
		int port = server.getAddress().getPort();
		SimpleMeterRegistry registry = new SimpleMeterRegistry();
		WikimediaSseIngestAdapter adapter = new WikimediaSseIngestAdapter(
				kafkaTemplate,
				JsonMapper.builder().build(),
				"http://127.0.0.1:" + port + "/stream",
				"wiki-recentchange",
				WebClient.create(),
				registry);
		try {
			adapter.run();
			long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
			while (requests.get() < 2 && System.nanoTime() < deadline) {
				Thread.sleep(50);
			}
			assertTrue(requests.get() >= 2, "requests=" + requests.get());
			verify(kafkaTemplate, never()).send(anyString(), anyString(), anyString());
			assertTrue(count(registry, WikibardMeters.INGEST_EVENTS, WikibardMeters.FILTERED) >= 1d);
			assertEquals(0d, count(registry, WikibardMeters.INGEST_EVENTS, WikibardMeters.PUBLISHED));
		}
		finally {
			adapter.dispose();
			server.stop(0);
		}
	}

	@Test
	void dropsTheLastEventIdWhenTheServerRejectsIt() throws Exception {
		List<String> headers = Collections.synchronizedList(new ArrayList<>());
		byte[] event = """
				id: ["x",0]
				data: {"wiki":"enwiki","title":"Wikibard","type":"edit","namespace":0,"server_name":"en.wikipedia.org"}

				""".getBytes(StandardCharsets.UTF_8);
		HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/stream", exchange -> {
			String header = exchange.getRequestHeaders().getFirst("Last-Event-ID");
			headers.add(header == null ? "" : header);
			if (headers.size() == 2) {
				byte[] body = "rejected".getBytes(StandardCharsets.UTF_8);
				exchange.sendResponseHeaders(400, body.length);
				try (OutputStream output = exchange.getResponseBody()) {
					output.write(body);
				}
				return;
			}
			exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
			exchange.sendResponseHeaders(200, event.length + 32);
			try (OutputStream output = exchange.getResponseBody()) {
				output.write(event);
				output.flush();
			}
		});
		server.start();
		@SuppressWarnings("unchecked")
		KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
		when(kafkaTemplate.send(anyString(), anyString(), anyString()))
				.thenReturn(CompletableFuture.completedFuture(null));
		int port = server.getAddress().getPort();
		WikimediaSseIngestAdapter adapter = new WikimediaSseIngestAdapter(
				kafkaTemplate,
				JsonMapper.builder().build(),
				"http://127.0.0.1:" + port + "/stream",
				"wiki-recentchange",
				WebClient.create(),
				new SimpleMeterRegistry());
		try {
			adapter.run();
			long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
			while (headers.size() < 3 && System.nanoTime() < deadline) {
				Thread.sleep(50);
			}
			assertEquals(List.of("", "[\"x\",0]", ""), headers.subList(0, Math.min(3, headers.size())),
					"headers=" + headers);
		}
		finally {
			adapter.dispose();
			server.stop(0);
		}
	}

	@Test
	void countsAnUnparseableEventWithoutPublishing() throws Exception {
		AtomicInteger requests = new AtomicInteger();
		byte[] event = """
				id: ["bad",1]
				data: not-json

				""".getBytes(StandardCharsets.UTF_8);
		HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/stream", exchange -> {
			requests.incrementAndGet();
			exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
			exchange.sendResponseHeaders(200, event.length + 32);
			try (OutputStream output = exchange.getResponseBody()) {
				output.write(event);
				output.flush();
			}
		});
		server.start();
		@SuppressWarnings("unchecked")
		KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
		when(kafkaTemplate.send(anyString(), anyString(), anyString()))
				.thenReturn(CompletableFuture.completedFuture(null));
		int port = server.getAddress().getPort();
		SimpleMeterRegistry registry = new SimpleMeterRegistry();
		WikimediaSseIngestAdapter adapter = new WikimediaSseIngestAdapter(
				kafkaTemplate,
				JsonMapper.builder().build(),
				"http://127.0.0.1:" + port + "/stream",
				"wiki-recentchange",
				WebClient.create(),
				registry);
		try {
			adapter.run();
			long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
			while (count(registry, WikibardMeters.INGEST_EVENTS, WikibardMeters.PARSE_FAILED) < 1d && System.nanoTime() < deadline) {
				Thread.sleep(50);
			}
			assertTrue(count(registry, WikibardMeters.INGEST_EVENTS, WikibardMeters.PARSE_FAILED) >= 1d, "requests=" + requests.get());
			verify(kafkaTemplate, never()).send(anyString(), anyString(), anyString());
		}
		finally {
			adapter.dispose();
			server.stop(0);
		}
	}

	private static double count(SimpleMeterRegistry registry, String name, String result) {
		Counter counter = registry.find(name).tag(WikibardMeters.TAG_RESULT, result).counter();
		return counter == null ? 0d : counter.count();
	}

}
