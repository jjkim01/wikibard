package com.tony.pelton.adapter.inbound;

import com.sun.net.httpserver.HttpServer;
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

class WikimediaSseAdapterTest {

	@Test
	void recognizesWikipediaHosts() {
		assertTrue(WikimediaSseAdapter.isWikipedia("en.wikipedia.org"));
		assertFalse(WikimediaSseAdapter.isWikipedia("meta.wikimedia.org"));
		assertFalse(WikimediaSseAdapter.isWikipedia("www.wikidata.org"));
		assertFalse(WikimediaSseAdapter.isWikipedia("commons.wikimedia.org"));
		assertFalse(WikimediaSseAdapter.isWikipedia("test.wikipedia.org"));
		assertFalse(WikimediaSseAdapter.isWikipedia("test2.wikipedia.org"));
		assertFalse(WikimediaSseAdapter.isWikipedia(null));
	}

	@Test
	void reconnectSpecUsesTransientErrors() {
		RetryBackoffSpec spec = WikimediaSseAdapter.reconnectSpec();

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
				data: {"wiki":"enwiki","title":"Pelton","type":"edit","namespace":0}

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
		WikimediaSseAdapter adapter = new WikimediaSseAdapter(
				kafkaTemplate,
				JsonMapper.builder().build(),
				"http://127.0.0.1:" + port + "/stream",
				WebClient.create());
		try {
			adapter.run();
			long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
			while (resume.get() == null && System.nanoTime() < deadline) {
				Thread.sleep(50);
			}
			assertEquals("[\"x\",0]", resume.get(), "requests=" + requests.get());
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
				data: {"wiki":"metawiki","title":"Pelton","type":"edit","namespace":0,"server_name":"meta.wikimedia.org"}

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
		WikimediaSseAdapter adapter = new WikimediaSseAdapter(
				kafkaTemplate,
				JsonMapper.builder().build(),
				"http://127.0.0.1:" + port + "/stream",
				WebClient.create());
		try {
			adapter.run();
			long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
			while (requests.get() < 2 && System.nanoTime() < deadline) {
				Thread.sleep(50);
			}
			assertTrue(requests.get() >= 2, "requests=" + requests.get());
			verify(kafkaTemplate, never()).send(anyString(), anyString(), anyString());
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
				data: {"wiki":"enwiki","title":"Pelton","type":"edit","namespace":0,"server_name":"en.wikipedia.org"}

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
		WikimediaSseAdapter adapter = new WikimediaSseAdapter(
				kafkaTemplate,
				JsonMapper.builder().build(),
				"http://127.0.0.1:" + port + "/stream",
				WebClient.create());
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

}
