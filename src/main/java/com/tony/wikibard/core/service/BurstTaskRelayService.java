package com.tony.wikibard.core.service;

import com.tony.wikibard.core.model.OutboxRelayReport;
import com.tony.wikibard.core.model.PendingBurstTask;
import com.tony.wikibard.core.port.in.RelayBurstTasksUseCase;
import com.tony.wikibard.core.port.out.BurstTaskOutboxPort;
import com.tony.wikibard.core.port.out.BurstTaskPublishPort;

import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public final class BurstTaskRelayService implements RelayBurstTasksUseCase {

	static final int BATCH_SIZE = 50;

	static final long PUBLISH_TIMEOUT_MILLIS = 10_000L;

	private final BurstTaskOutboxPort outboxPort;

	private final BurstTaskPublishPort publishPort;

	public BurstTaskRelayService(BurstTaskOutboxPort outboxPort, BurstTaskPublishPort publishPort) {
		this.outboxPort = outboxPort;
		this.publishPort = publishPort;
	}

	@Override
	public OutboxRelayReport relayPending() {
		List<PendingBurstTask> pending = outboxPort.findPending(BATCH_SIZE);
		int published = 0;
		for (PendingBurstTask entry : pending) {
			if (!publish(entry)) {
				return new OutboxRelayReport(published, true);
			}
			outboxPort.removePublished(entry.id());
			published++;
		}
		return new OutboxRelayReport(published, false);
	}

	private boolean publish(PendingBurstTask entry) {
		try {
			publishPort.publish(entry.task()).get(PUBLISH_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
			return true;
		}
		catch (ExecutionException | TimeoutException ex) {
			return false;
		}
		catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
			return false;
		}
	}

}
