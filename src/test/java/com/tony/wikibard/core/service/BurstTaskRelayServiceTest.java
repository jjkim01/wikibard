package com.tony.wikibard.core.service;

import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.model.OutboxRelayReport;
import com.tony.wikibard.core.model.PendingBurstTask;
import com.tony.wikibard.core.port.out.BurstTaskPublishPort;
import com.tony.wikibard.support.InMemoryBurstTaskOutboxAdapter;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class BurstTaskRelayServiceTest {

	private final InMemoryBurstTaskOutboxAdapter outbox = new InMemoryBurstTaskOutboxAdapter();

	private final List<String> published = new ArrayList<>();

	@Test
	void publishesPendingTasksInStorageOrderAndRemovesThemFromTheOutbox() {
		outbox.save(task("first"));
		outbox.save(task("second"));
		BurstTaskRelayService service = new BurstTaskRelayService(outbox, accepting());

		OutboxRelayReport report = service.relayPending();

		assertEquals(new OutboxRelayReport(2, false), report);
		assertEquals(List.of("first", "second"), published);
		assertEquals(0, outbox.pendingCount());
	}

	@Test
	void stopsAtTheFirstFailureAndKeepsTheRestForTheNextRound() {
		outbox.save(task("first"));
		outbox.save(task("second"));
		outbox.save(task("third"));
		BurstTaskRelayService service = new BurstTaskRelayService(outbox, failingOn("second"));

		OutboxRelayReport report = service.relayPending();

		assertEquals(new OutboxRelayReport(1, true), report);
		assertEquals(List.of("first"), published);
		assertEquals(2, outbox.pendingCount());
	}

	@Test
	void publishesTheRemainingTasksOnceTheQueueRecovers() {
		outbox.save(task("first"));
		outbox.save(task("second"));
		new BurstTaskRelayService(outbox, failingOn("first")).relayPending();

		OutboxRelayReport report = new BurstTaskRelayService(outbox, accepting()).relayPending();

		assertEquals(new OutboxRelayReport(2, false), report);
		assertEquals(List.of("first", "second"), published);
		assertEquals(0, outbox.pendingCount());
	}

	@Test
	void doesNothingWhenTheOutboxIsEmpty() {
		BurstTaskRelayService service = new BurstTaskRelayService(outbox, accepting());

		assertEquals(new OutboxRelayReport(0, false), service.relayPending());
		assertEquals(List.of(), published);
	}

	@Test
	void letsAnOutboxReadFailurePropagateToTheCaller() {
		InMemoryBurstTaskOutboxAdapter broken = new InMemoryBurstTaskOutboxAdapter() {
			@Override
			public List<PendingBurstTask> findPending(int limit) {
				throw new IllegalStateException("db down");
			}
		};
		BurstTaskRelayService service = new BurstTaskRelayService(broken, accepting());

		assertThrows(IllegalStateException.class, service::relayPending);
	}

	private BurstTaskPublishPort accepting() {
		return task -> {
			published.add(task.title());
			return CompletableFuture.completedFuture(null);
		};
	}

	private BurstTaskPublishPort failingOn(String title) {
		return task -> {
			if (task.title().equals(title)) {
				return CompletableFuture.failedFuture(new IllegalStateException("broker"));
			}
			published.add(task.title());
			return CompletableFuture.completedFuture(null);
		};
	}

	private static BurstTask task(String title) {
		return new BurstTask("enwiki", title, 3L, "stats", 1_700_000_000_000L, null);
	}

}
