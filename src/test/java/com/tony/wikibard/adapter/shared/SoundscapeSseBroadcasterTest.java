package com.tony.wikibard.adapter.shared;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SoundscapeSseBroadcasterTest {

	private static final Duration NO_HEARTBEAT = Duration.ofHours(1);

	private final CountDownLatch neverReleased = new CountDownLatch(1);

	private SoundscapeSseBroadcaster broadcaster;

	@AfterEach
	void tearDown() {
		neverReleased.countDown();
		if (broadcaster != null) {
			broadcaster.closeAll();
		}
	}

	@Test
	void aClientThatStopsReadingDoesNotBlockBroadcasting() {
		broadcaster = broadcaster(() -> new RecordingEmitter(neverReleased), 10, 8, NO_HEARTBEAT);
		broadcaster.subscribe();

		assertTimeoutPreemptively(Duration.ofSeconds(2), () -> {
			for (int i = 0; i < 1_000; i++) {
				broadcaster.broadcastEdit("enwiki", "Title-" + i, "ann", false, 10L);
			}
		});

		assertEquals(0, broadcaster.clientCount());
	}

	@Test
	void disconnectsOnlyTheStuckClientWhileOthersKeepReceivingInOrder() throws Exception {
		List<RecordingEmitter> created = new CopyOnWriteArrayList<>();
		broadcaster = broadcaster(() -> {
			RecordingEmitter emitter = created.isEmpty() ? new RecordingEmitter(neverReleased) : new RecordingEmitter(null);
			created.add(emitter);
			return emitter;
		}, 10, 64, NO_HEARTBEAT);
		broadcaster.subscribe();
		broadcaster.subscribe();
		RecordingEmitter healthy = created.get(1);

		for (int i = 0; i < 100; i++) {
			broadcaster.broadcastEdit("enwiki", "Title-" + i, "ann", false, 10L);
			Thread.sleep(1);
		}

		awaitTrue(() -> broadcaster.clientCount() == 1);
		awaitTrue(() -> healthy.sent.size() == 100);
		for (int i = 0; i < 100; i++) {
			assertTrue(healthy.sent.get(i).contains("\"Title-" + i + "\""), "순서 " + i);
		}
	}

	@Test
	void refusesNewConnectionsOverTheLimit() {
		broadcaster = broadcaster(() -> new RecordingEmitter(null), 2, 8, NO_HEARTBEAT);

		assertTrue(broadcaster.subscribe().isPresent());
		assertTrue(broadcaster.subscribe().isPresent());
		assertTrue(broadcaster.subscribe().isEmpty());
		assertEquals(2, broadcaster.clientCount());
	}

	@Test
	void dropsAClientWhoseSendFails() throws Exception {
		broadcaster = broadcaster(FailingEmitter::new, 10, 8, NO_HEARTBEAT);
		broadcaster.subscribe();

		broadcaster.broadcastStatus("enwiki", "Wikibard", "PROCESSING");

		awaitTrue(() -> broadcaster.clientCount() == 0);
	}

	@Test
	void sendsKeepAliveCommentsPeriodically() throws Exception {
		RecordingEmitter emitter = new RecordingEmitter(null);
		broadcaster = broadcaster(() -> emitter, 10, 8, Duration.ofMillis(20));
		broadcaster.subscribe();

		awaitTrue(() -> emitter.sent.stream().anyMatch(text -> text.contains(":keepalive")));
	}

	private SoundscapeSseBroadcaster broadcaster(Supplier<SseEmitter> factory, int maxClients, int queueCapacity, Duration heartbeat) {
		return new SoundscapeSseBroadcaster(JsonMapper.builder().build(), factory, maxClients, queueCapacity, heartbeat);
	}

	private static void awaitTrue(BooleanSupplier condition) throws InterruptedException {
		long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
		while (!condition.getAsBoolean()) {
			if (System.nanoTime() > deadline) {
				throw new AssertionError("조건이 5초 안에 맞지 않았습니다.");
			}
			Thread.sleep(10);
		}
	}

	/**
	 * 보낸 이벤트를 글자로 남긴다. gate가 있으면 첫 전송에서 풀릴 때까지 멈춰, 읽지 않는 클라이언트를 흉내 낸다.
	 */
	private static final class RecordingEmitter extends SseEmitter {

		private final List<String> sent = new CopyOnWriteArrayList<>();

		private final CountDownLatch gate;

		private RecordingEmitter(CountDownLatch gate) {
			this.gate = gate;
		}

		@Override
		public void send(SseEventBuilder builder) throws IOException {
			if (gate != null) {
				try {
					gate.await();
				}
				catch (InterruptedException ex) {
					Thread.currentThread().interrupt();
					throw new IOException("interrupted", ex);
				}
			}
			StringBuilder text = new StringBuilder();
			builder.build().forEach(part -> text.append(part.getData()));
			sent.add(text.toString());
		}

	}

	private static final class FailingEmitter extends SseEmitter {

		@Override
		public void send(SseEventBuilder builder) throws IOException {
			throw new IOException("client went away");
		}

	}

}
