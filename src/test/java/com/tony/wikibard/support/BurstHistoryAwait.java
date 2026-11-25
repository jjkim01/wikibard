package com.tony.wikibard.support;

import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.SummaryStatus;
import com.tony.wikibard.core.port.out.BurstHistoryPort;
import org.awaitility.Awaitility;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

public final class BurstHistoryAwait {

	private BurstHistoryAwait() {
	}

	public static BurstHistory awaitStatus(BurstHistoryPort port, UUID id, SummaryStatus status) {
		return await(port, history -> history.id().equals(id) && history.summaryStatus() == status);
	}

	public static BurstHistory awaitTitle(BurstHistoryPort port, String title, SummaryStatus status) {
		return await(port, history -> history.title().equals(title) && history.summaryStatus() == status);
	}

	private static BurstHistory await(BurstHistoryPort port, Predicate<BurstHistory> condition) {
		AtomicReference<BurstHistory> found = new AtomicReference<>();
		Awaitility.await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(200)).until(() -> {
			Optional<BurstHistory> history = port.findRecent(100).stream().filter(condition).findFirst();
			history.ifPresent(found::set);
			return history.isPresent();
		});
		return found.get();
	}

}
