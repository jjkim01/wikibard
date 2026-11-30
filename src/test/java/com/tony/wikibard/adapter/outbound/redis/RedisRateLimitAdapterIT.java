package com.tony.wikibard.adapter.outbound.redis;

import com.tony.wikibard.support.TestcontainersConfiguration;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.redis.test.autoconfigure.DataRedisTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DataRedisTest
@Import({TestcontainersConfiguration.class, RedisRateLimitAdapter.class})
@Tag("integration")
class RedisRateLimitAdapterIT {

	@Autowired
	private RedisRateLimitAdapter adapter;

	@Autowired
	private StringRedisTemplate redis;

	@Test
	void allowsUpToTheLimitWithinTheWindow() {
		String key = "it:" + UUID.randomUUID();

		assertTrue(adapter.tryAcquire(key, 3, 60_000L));
		assertTrue(adapter.tryAcquire(key, 3, 60_000L));
		assertTrue(adapter.tryAcquire(key, 3, 60_000L));
		assertFalse(adapter.tryAcquire(key, 3, 60_000L));
		assertTrue(adapter.tryAcquire("it:" + UUID.randomUUID(), 3, 60_000L));
	}

	@Test
	void opensAgainAfterTheWindowAndAlwaysSetsAnExpiry() throws InterruptedException {
		String key = "it:" + UUID.randomUUID();

		assertTrue(adapter.tryAcquire(key, 1, 200L));
		assertFalse(adapter.tryAcquire(key, 1, 200L));
		Long ttl = redis.getExpire("wiki:ratelimit:" + key);
		assertTrue(ttl != null && ttl >= 0L, "만료가 걸려 있어야 합니다. ttl=" + ttl);

		Thread.sleep(400L);

		assertTrue(adapter.tryAcquire(key, 1, 200L));
	}

}
