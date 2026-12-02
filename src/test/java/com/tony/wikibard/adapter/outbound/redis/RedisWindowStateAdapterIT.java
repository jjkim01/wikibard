package com.tony.wikibard.adapter.outbound.redis;

import com.tony.wikibard.core.port.out.WindowCounts;
import com.tony.wikibard.core.port.out.WindowObservation;
import com.tony.wikibard.support.InMemoryWindowStateAdapter;
import com.tony.wikibard.support.SimpleMeterRegistryConfiguration;
import com.tony.wikibard.support.TestcontainersConfiguration;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.redis.test.autoconfigure.DataRedisTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DataRedisTest
@Import({TestcontainersConfiguration.class, SimpleMeterRegistryConfiguration.class, RedisWindowStateAdapter.class})
@Tag("integration")
class RedisWindowStateAdapterIT {

	private static final long T0 = 1_700_000_000_000L;

	@Autowired
	private RedisWindowStateAdapter adapter;

	@Autowired
	private StringRedisTemplate redis;

	@Test
	void countsThreeDistinctMembersInTheInclusiveWindow() {
		String article = key();
		long from = T0 - 300_000L;
		adapter.observe(observation(article, T0, from, "a", "ann", false));
		adapter.observe(observation(article, T0 + 1_000, from, "b", "ann", false));

		WindowCounts counts = adapter.observe(observation(article, T0 + 2_000, from, "c", "ann", false));

		assertEquals(3L, counts.edits());
	}

	@Test
	void doesNotIncreaseTheCountWhenTheSameMemberIsObservedAgain() {
		String article = key();
		long from = T0 - 300_000L;
		adapter.observe(observation(article, T0, from, "a", "ann", false));
		adapter.observe(observation(article, T0 + 1_000, from, "b", "ann", false));
		adapter.observe(observation(article, T0 + 2_000, from, "c", "ann", false));

		WindowCounts counts = adapter.observe(observation(article, T0 + 2_500, from, "b", "ann", false));

		assertEquals(3L, counts.edits());
		assertEquals(3L, redis.opsForZSet().zCard(article));
	}

	@Test
	void setsKeyTtlLongerThanTheTenMinuteWindow() {
		String article = key();
		adapter.observe(observation(article, T0, T0 - 600_000L, "a", "ann", false));

		Long ttl = redis.getExpire(article);
		assertNotNull(ttl);
		assertTrue(ttl > 600L && ttl <= 900L, "ttl=" + ttl);
	}

	@Test
	void observeKeepsAnEditExactlyFiveMinutesOld() {
		String article = key();
		long now = T0 + 300_000L;
		long from = now - 300_000L;
		redis.opsForZSet().add(article, "edge", from);

		WindowCounts counts = adapter.observe(observation(article, now, from, "fresh", "ann", false));

		assertEquals(2L, counts.edits());
		assertNotNull(redis.opsForZSet().score(article, "edge"));
	}

	@Test
	void observeDropsAnEditFiveMinutesAndOneMilliOld() {
		String article = key();
		long now = T0 + 300_000L;
		long from = now - 300_000L;
		redis.opsForZSet().add(article, "stale", from - 1);

		WindowCounts counts = adapter.observe(observation(article, now, from, "fresh", "ann", false));

		assertEquals(1L, counts.edits());
		assertEquals(1L, redis.opsForZSet().zCard(article));
		assertNull(redis.opsForZSet().score(article, "stale"));
	}

	@Test
	void observeCountsDistinctUsers() {
		String article = key();
		WindowCounts latest = null;
		for (int i = 0; i < 3; i++) {
			long now = T0 + i;
			latest = adapter.observe(observation(article, now, now - 300_000L, "edit-" + i, "ann", false));
		}

		assertNotNull(latest);
		assertEquals(3L, latest.edits());
		assertEquals(1L, latest.uniqueHumanEditors());
	}

	@Test
	void observeDoesNotCountBotsAsEditors() {
		String article = key();
		long from = T0 - 300_000L;
		adapter.observe(observation(article, T0, from, "edit-1", "ann", false));
		adapter.observe(observation(article, T0 + 1, from, "edit-2", "fix-bot", true));
		WindowCounts latest = adapter.observe(observation(article, T0 + 2, from, "edit-3", "other-bot", true));

		assertEquals(3L, latest.edits());
		assertEquals(2L, latest.botEdits());
		assertEquals(1L, latest.uniqueHumanEditors());
	}

	@Test
	void observeMatchesTheInMemoryReference() {
		InMemoryWindowStateAdapter memory = new InMemoryWindowStateAdapter();
		String article = key();
		long[] times = {T0, T0 + 60_000L, T0 + 120_000L, T0 + 300_000L, T0 + 300_001L, T0 + 360_000L, T0 + 420_000L, T0 + 480_000L, T0 + 540_000L, T0 + 600_000L};
		String[] users = {"ann", "bea", "ann", "cara", "dan", "ann", "bea", "erin", "bot", "cara"};
		boolean[] bots = {false, true, false, false, false, false, false, true, true, false};
		for (int i = 0; i < times.length; i++) {
			long from = times[i] - 300_000L;
			WindowObservation observation = observation(article, times[i], from, "m-" + i, users[i], bots[i]);
			assertEquals(memory.observe(observation), adapter.observe(observation));
		}
	}

	@Test
	void observeMergesNullUsersIntoOneEditor() {
		InMemoryWindowStateAdapter memory = new InMemoryWindowStateAdapter();
		String article = key();
		long from = T0 - 300_000L;
		String[] members = {"m-1", "m-2", "m-3"};
		String[] users = {null, null, "ann"};
		WindowCounts latest = null;
		for (int i = 0; i < members.length; i++) {
			WindowObservation observation = observation(article, T0 + i, from, members[i], users[i], false);
			WindowCounts inMemory = memory.observe(observation);
			WindowCounts inRedis = adapter.observe(observation);
			assertEquals(inMemory, inRedis);
			latest = inRedis;
		}

		assertNotNull(latest);
		assertEquals(3L, latest.edits());
		assertEquals(2L, latest.uniqueHumanEditors());
	}

	@Test
	void observeIsAtomicUnderConcurrency() throws Exception {
		String article = key();
		long now = T0;
		long from = now - 300_000L;
		int threads = 16;
		ExecutorService pool = Executors.newFixedThreadPool(threads);
		CountDownLatch start = new CountDownLatch(1);
		CountDownLatch done = new CountDownLatch(threads);
		long[] seen = new long[threads];
		AtomicReference<Throwable> failure = new AtomicReference<>();
		for (int i = 0; i < threads; i++) {
			int index = i;
			pool.submit(() -> {
				try {
					start.await();
					WindowCounts counts = adapter.observe(observation(article, now, from, "m-" + index, "user-" + index, false));
					seen[index] = counts.edits();
				}
				catch (Throwable ex) {
					failure.set(ex);
				}
				finally {
					done.countDown();
				}
			});
		}
		start.countDown();
		assertTrue(done.await(30, TimeUnit.SECONDS));
		pool.shutdown();
		assertNull(failure.get());
		Set<Long> values = new HashSet<>();
		for (long value : seen) {
			values.add(value);
		}
		assertEquals(16, values.size(), "counts=" + values);
		for (long expected = 1; expected <= threads; expected++) {
			assertTrue(values.contains(expected), "counts=" + values);
		}
		assertEquals(16L, redis.opsForZSet().zCard(article));
	}

	private static WindowObservation observation(String article, long now, long from, String member, String user, boolean bot) {
		return new WindowObservation(
				article,
				article + ":bot",
				article + ":users",
				now,
				from,
				member,
				user,
				bot);
	}

	private static String key() {
		return "wiki:burst:it:" + UUID.randomUUID();
	}

}
