package com.tony.pelton.adapter.outbound;

import com.tony.pelton.support.TestcontainersConfiguration;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.redis.test.autoconfigure.DataRedisTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DataRedisTest
@Import({TestcontainersConfiguration.class, RedisWindowStateAdapter.class})
@Tag("integration")
class RedisWindowStateAdapterIT {

	private static final long T0 = 1_700_000_000_000L;

	@Autowired
	private RedisWindowStateAdapter adapter;

	@Autowired
	private StringRedisTemplate redis;

	@Test
	void countsThreeDistinctMembersInTheInclusiveWindow() {
		String key = key();
		adapter.record(key, T0, "a");
		adapter.record(key, T0 + 1_000, "b");
		adapter.record(key, T0 + 2_000, "c");

		assertEquals(3L, adapter.countBetween(key, T0, T0 + 2_000));
	}

	@Test
	void doesNotIncreaseTheCountWhenTheSameMemberIsRecordedAgain() {
		String key = key();
		adapter.record(key, T0, "a");
		adapter.record(key, T0 + 1_000, "b");
		adapter.record(key, T0 + 2_000, "c");
		adapter.record(key, T0 + 1_500, "b");

		assertEquals(3L, adapter.countBetween(key, T0, T0 + 2_000));
	}

	@Test
	void removesScoresAtOrBelowTheWindowStart() {
		String key = key();
		adapter.record(key, T0, "keep");
		adapter.record(key, T0 - 5_000, "drop");
		assertEquals(2L, redis.opsForZSet().zCard(key));

		assertEquals(1L, adapter.countBetween(key, T0, T0));
		assertEquals(1L, redis.opsForZSet().zCard(key));
	}

	@Test
	void setsKeyTtlWithinTenMinutes() {
		String key = key();
		adapter.record(key, T0, "a");

		Long ttl = redis.getExpire(key);
		assertNotNull(ttl);
		assertTrue(ttl > 0L && ttl <= 600L);
	}

	private static String key() {
		return "wiki:burst:it:" + UUID.randomUUID();
	}

}
