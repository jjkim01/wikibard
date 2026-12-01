package com.tony.wikibard.support;

import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.SummaryStatus;
import com.tony.wikibard.core.port.out.BurstHistoryPort;
import org.awaitility.Awaitility;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

public final class BurstHistoryAwait {

	private BurstHistoryAwait() {
	}

	public static BurstHistory awaitStatus(BurstHistoryPort port, UUID id, SummaryStatus status) {
		AtomicReference<BurstHistory> found = new AtomicReference<>();
		Awaitility.await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(200)).until(() -> {
			Optional<BurstHistory> history = port.findById(id).filter(stored -> stored.summaryStatus() == status);
			history.ifPresent(found::set);
			return history.isPresent();
		});
		return found.get();
	}

}
