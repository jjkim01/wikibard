package com.tony.wikibard.support;

import com.tony.wikibard.core.port.out.WindowCounts;
import com.tony.wikibard.core.port.out.WindowObservation;
import com.tony.wikibard.core.port.out.WindowStateStorePort;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 외부 Redis 없이 슬라이딩 윈도우를 보관하는 인메모리 저장소.
 * 키마다 멤버는 하나이고, 값은 마지막 관측 시각이다.
 */
public class InMemoryWindowStateAdapter implements WindowStateStorePort {

	static final long RETENTION_MILLIS = 300_000L;

	private final ConcurrentHashMap<String, Window> windows = new ConcurrentHashMap<>();

	@Override
	public WindowCounts observe(WindowObservation observation) {
		record(observation.articleKey(), observation.nowEpochMillis(), observation.member());
		if (observation.bot()) {
			record(observation.botKey(), observation.nowEpochMillis(), observation.member());
		}
		record(observation.userKey(), observation.nowEpochMillis(), observation.user());
		record(observation.globalKey(), observation.nowEpochMillis(), observation.wiki());
		long from = observation.fromEpochMillisInclusive();
		long now = observation.nowEpochMillis();
		return new WindowCounts(
				countBetween(observation.articleKey(), from, now),
				countBetween(observation.userKey(), from, now),
				countBetween(observation.botKey(), from, now),
				countBetween(observation.globalKey(), from, now));
	}

	private void record(String key, long epochMillis, String member) {
		windows.compute(key, (ignored, window) -> {
			Window current = window == null ? new Window() : window;
			current.record(epochMillis, member);
			return current.isEmpty() ? null : current;
		});
	}

	private long countBetween(String key, long fromEpochMillisInclusive, long toEpochMillisInclusive) {
		long[] count = new long[1];
		windows.computeIfPresent(key, (ignored, window) -> {
			count[0] = window.countBetween(fromEpochMillisInclusive, toEpochMillisInclusive);
			return window.isEmpty() ? null : window;
		});
		return count[0];
	}

	private static final class Window {

		private final Object lock = new Object();

		private final Map<String, Long> members = new HashMap<>();

		void record(long epochMillis, String member) {
			synchronized (lock) {
				members.put(member, epochMillis);
				evict(epochMillis);
			}
		}

		long countBetween(long fromEpochMillisInclusive, long toEpochMillisInclusive) {
			synchronized (lock) {
				evict(toEpochMillisInclusive);
				long count = 0L;
				for (Long timestamp : members.values()) {
					if (timestamp >= fromEpochMillisInclusive && timestamp <= toEpochMillisInclusive) {
						count++;
					}
				}
				return count;
			}
		}

		boolean isEmpty() {
			synchronized (lock) {
				return members.isEmpty();
			}
		}

		private void evict(long nowEpochMillis) {
			long cutoff = nowEpochMillis - RETENTION_MILLIS;
			members.entrySet().removeIf(entry -> entry.getValue() < cutoff);
		}

	}

}
