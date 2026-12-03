package com.tony.wikibard.adapter.inbound.wikimedia;

import com.sun.net.httpserver.HttpServer;
import com.tony.wikibard.adapter.shared.WikibardMeters;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.KafkaException;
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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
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

	/**
	 * Kafka가 멈추면 send가 프로듀서 대기 시간(max.block.ms)만큼 호출한 스레드를 붙잡는다. 그 스레드가 Netty
	 * 이벤트 루프면 같은 루프를 나눠 쓰는 다른 WebClient 연결도 함께 기다린다.
	 */
	@Test
	void publishesOutsideTheNettyEventLoop() throws Exception {
		List<String> threads = Collections.synchronizedList(new ArrayList<>());
		@SuppressWarnings("unchecked")
		KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
		when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenAnswer(invocation -> {
			threads.add(Thread.currentThread().getName());
			return CompletableFuture.completedFuture(null);
		});
		List<String> resumeHeaders = Collections.synchronizedList(new ArrayList<>());
		runAgainst(kafkaTemplate, threeEvents(resumeHeaders), registry -> !threads.isEmpty(), Duration.ofSeconds(10));

		assertFalse(threads.isEmpty(), "발행이 한 번은 일어나야 합니다.");
		assertTrue(threads.stream().noneMatch(name -> name.startsWith("reactor-http")),
				"Netty 이벤트 루프에서 발행하면 안 됩니다. threads=" + threads);
	}

	/**
	 * 발행에 실패한 편집 이벤트를 건너뛰고 뒤의 이벤트 위치를 기억하면, 다시 연결해도 실패한 이벤트는 돌아오지 않는다.
	 * 실패하면 마지막으로 발행한 위치부터 다시 받아야 한다.
	 */
	@Test
	void resumesFromTheLastPublishedEventWhenASendFails() throws Exception {
		@SuppressWarnings("unchecked")
		KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
		when(kafkaTemplate.send(anyString(), anyString(), anyString()))
				.thenReturn(CompletableFuture.completedFuture(null));
		when(kafkaTemplate.send(anyString(), eq("enwiki:B"), anyString()))
				.thenThrow(new KafkaException("Send failed"))
				.thenReturn(CompletableFuture.completedFuture(null));
		List<String> resumeHeaders = Collections.synchronizedList(new ArrayList<>());
		SimpleMeterRegistry registry = runAgainst(kafkaTemplate, threeEvents(resumeHeaders),
				ignored -> resumeHeaders.size() >= 2, Duration.ofSeconds(10));

		assertTrue(resumeHeaders.size() >= 2, "다시 연결해야 합니다. headers=" + resumeHeaders);
		assertEquals("[\"a\",1]", resumeHeaders.get(1), "마지막으로 발행한 위치부터 다시 받아야 합니다.");
		verify(kafkaTemplate, atLeast(2)).send(anyString(), eq("enwiki:B"), anyString());
		assertTrue(registry.counter(WikibardMeters.INGEST_PUBLISH_FAILURES).count() >= 1d);
		assertEquals(0d, count(registry, WikibardMeters.INGEST_EVENTS, WikibardMeters.PARSE_FAILED),
				"발행 실패를 형식 오류로 세면 안 됩니다.");
	}

	/** 요청마다 Last-Event-ID를 남기고, 문서 A, B, C의 편집 이벤트를 보낸 뒤 연결을 끊는다. */
	private static com.sun.net.httpserver.HttpHandler threeEvents(List<String> resumeHeaders) {
		byte[] events = """
				id: ["a",1]
				data: {"wiki":"enwiki","title":"A","type":"edit","namespace":0,"server_name":"en.wikipedia.org"}

				id: ["b",2]
				data: {"wiki":"enwiki","title":"B","type":"edit","namespace":0,"server_name":"en.wikipedia.org"}

				id: ["c",3]
				data: {"wiki":"enwiki","title":"C","type":"edit","namespace":0,"server_name":"en.wikipedia.org"}

				""".getBytes(StandardCharsets.UTF_8);
		return exchange -> {
			String header = exchange.getRequestHeaders().getFirst("Last-Event-ID");
			resumeHeaders.add(header == null ? "" : header);
			exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
			exchange.sendResponseHeaders(200, events.length + 32);
			try (OutputStream output = exchange.getResponseBody()) {
				output.write(events);
				output.flush();
			}
		};
	}

	private static SimpleMeterRegistry runAgainst(KafkaTemplate<String, String> kafkaTemplate,
			com.sun.net.httpserver.HttpHandler handler, java.util.function.Predicate<SimpleMeterRegistry> done,
			Duration maxWait) throws Exception {
		HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/stream", handler);
		server.start();
		SimpleMeterRegistry registry = new SimpleMeterRegistry();
		WikimediaSseIngestAdapter adapter = new WikimediaSseIngestAdapter(
				kafkaTemplate,
				JsonMapper.builder().build(),
				"http://127.0.0.1:" + server.getAddress().getPort() + "/stream",
				"wiki-recentchange",
				WebClient.create(),
				registry,
				Duration.ofSeconds(30),
				WikimediaSseIngestAdapter.reconnectSpec(Duration.ofMillis(50), Duration.ofMillis(200)));
		try {
			adapter.run();
			long deadline = System.nanoTime() + maxWait.toNanos();
			while (!done.test(registry) && System.nanoTime() < deadline) {
				Thread.sleep(50);
			}
			return registry;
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


	private static final byte[] ONE_EVENT = """
			id: ["y",0]
			data: {"wiki":"enwiki","title":"Wikibard","type":"edit","namespace":0,"server_name":"en.wikipedia.org"}

			""".getBytes(StandardCharsets.UTF_8);

	@Test
	void reconnectsWhenTheStreamGoesSilent() throws Exception {
		AtomicInteger requests = new AtomicInteger();
		int connections = runAgainst(exchange -> {
			requests.incrementAndGet();
			exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
			exchange.sendResponseHeaders(200, 0);
			OutputStream output = exchange.getResponseBody();
			output.write(ONE_EVENT);
			output.flush();
			sleepQuietly(Duration.ofSeconds(5));
			exchange.close();
		}, Duration.ofMillis(500), 2, Duration.ofSeconds(10));

		assertTrue(connections >= 2, "조용히 멈춘 연결을 버리고 다시 연결해야 합니다. requests=" + requests.get());
	}

	@Test
	void reconnectsWhenTheServerEndsTheStreamWithoutAnError() throws Exception {
		AtomicInteger requests = new AtomicInteger();
		int connections = runAgainst(exchange -> {
			requests.incrementAndGet();
			exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
			exchange.sendResponseHeaders(200, 0);
			try (OutputStream output = exchange.getResponseBody()) {
				output.write(ONE_EVENT);
			}
		}, Duration.ofSeconds(30), 2, Duration.ofSeconds(10));

		assertTrue(connections >= 2, "정상 종료 뒤에도 다시 연결해야 합니다. requests=" + requests.get());
	}

	@Test
	void keepsTheConnectionWhileHeartbeatCommentsArrive() throws Exception {
		AtomicInteger requests = new AtomicInteger();
		int connections = runAgainst(exchange -> {
			requests.incrementAndGet();
			exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
			exchange.sendResponseHeaders(200, 0);
			OutputStream output = exchange.getResponseBody();
			output.write(ONE_EVENT);
			output.flush();
			for (int i = 0; i < 45; i++) {
				sleepQuietly(Duration.ofMillis(100));
				output.write(":heartbeat\n\n".getBytes(StandardCharsets.UTF_8));
				output.flush();
			}
			sleepQuietly(Duration.ofSeconds(5));
			exchange.close();
		}, Duration.ofMillis(300), Integer.MAX_VALUE, Duration.ofMillis(3_500));

		assertEquals(1, requests.get(), "하트비트가 오는 동안에는 다시 연결하지 않아야 합니다.");
		assertEquals(1, connections);
	}

	/**
	 * 테스트 서버에 연결해 연결 횟수가 enoughConnections에 닿거나 maxWait가 지날 때까지 돌린 뒤, 연결이 맺어진 횟수를
	 * 돌려준다. 재연결 대기는 실제 값(1초부터, 무작위 흔들림 포함) 대신 짧은 값을 써서, 컴퓨터가 바쁠 때도 결과가
	 * 대기 시간에 좌우되지 않게 한다.
	 */
	private static int runAgainst(com.sun.net.httpserver.HttpHandler handler, Duration readTimeout,
			int enoughConnections, Duration maxWait) throws Exception {
		HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		ExecutorService executor = Executors.newCachedThreadPool();
		server.setExecutor(executor);
		server.createContext("/stream", handler);
		server.start();
		@SuppressWarnings("unchecked")
		KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
		when(kafkaTemplate.send(anyString(), anyString(), anyString()))
				.thenReturn(CompletableFuture.completedFuture(null));
		SimpleMeterRegistry registry = new SimpleMeterRegistry();
		WikimediaSseIngestAdapter adapter = new WikimediaSseIngestAdapter(
				kafkaTemplate,
				JsonMapper.builder().build(),
				"http://127.0.0.1:" + server.getAddress().getPort() + "/stream",
				"wiki-recentchange",
				WebClient.create(),
				registry,
				readTimeout,
				WikimediaSseIngestAdapter.reconnectSpec(Duration.ofMillis(50), Duration.ofMillis(200)));
		try {
			adapter.run();
			long deadline = System.nanoTime() + maxWait.toNanos();
			while (registry.counter(WikibardMeters.INGEST_SSE_CONNECTIONS).count() < enoughConnections
					&& System.nanoTime() < deadline) {
				Thread.sleep(50);
			}
			return (int) registry.counter(WikibardMeters.INGEST_SSE_CONNECTIONS).count();
		}
		finally {
			adapter.dispose();
			server.stop(0);
			executor.shutdownNow();
		}
	}

	private static void sleepQuietly(Duration duration) {
		try {
			Thread.sleep(duration);
		}
		catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
		}
	}

}
