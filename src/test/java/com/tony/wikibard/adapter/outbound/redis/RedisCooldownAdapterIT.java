package com.tony.wikibard.adapter.outbound.redis;

import com.tony.wikibard.support.SimpleMeterRegistryConfiguration;
import com.tony.wikibard.support.TestcontainersConfiguration;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.redis.test.autoconfigure.DataRedisTest;
import org.springframework.context.annotation.Import;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.output.IntegerOutput;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.lettuce.LettuceConnection;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DataRedisTest
@Import({TestcontainersConfiguration.class, SimpleMeterRegistryConfiguration.class, RedisCooldownAdapter.class})
@Tag("integration")
class RedisCooldownAdapterIT {

	private static final long T0 = 1_700_000_000_000L;

	@Autowired
	private RedisCooldownAdapter adapter;

	@Autowired
	private StringRedisTemplate redis;

	@Autowired
	private RedisConnectionFactory connectionFactory;

	@Test
	void reopensExactlyAtUntil() {
		String key = key();

		assertTrue(adapter.tryAcquire(key, T0, 300_000L));
		assertFalse(adapter.tryAcquire(key, T0 + 299_999L, 300_000L));
		assertTrue(adapter.tryAcquire(key, T0 + 300_000L, 300_000L));
	}

	@Test
	void onlyOneOfTwoClientsAcquires() throws Exception {
		String key = key();
		LettuceConnectionFactory firstFactory = standaloneFactory();
		LettuceConnectionFactory secondFactory = null;
		ExecutorService pool = Executors.newFixedThreadPool(16);
		try {
			secondFactory = standaloneFactory();
			StringRedisTemplate firstTemplate = new StringRedisTemplate(firstFactory);
			firstTemplate.afterPropertiesSet();
			StringRedisTemplate secondTemplate = new StringRedisTemplate(secondFactory);
			secondTemplate.afterPropertiesSet();
			assertNotEquals(clientId(firstTemplate), clientId(secondTemplate));

			RedisCooldownAdapter first = new RedisCooldownAdapter(firstTemplate, new SimpleMeterRegistry());
			RedisCooldownAdapter second = new RedisCooldownAdapter(secondTemplate, new SimpleMeterRegistry());
			int threads = 16;
			CountDownLatch start = new CountDownLatch(1);
			CountDownLatch done = new CountDownLatch(threads);
			AtomicInteger wins = new AtomicInteger();
			AtomicReference<Throwable> failure = new AtomicReference<>();
			for (int i = 0; i < threads; i++) {
				RedisCooldownAdapter current = i < 8 ? first : second;
				pool.submit(() -> {
					try {
						start.await();
						if (current.tryAcquire(key, T0, 300_000L)) {
							wins.incrementAndGet();
						}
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
			assertNull(failure.get());
			assertEquals(1, wins.get());
		}
		finally {
			pool.shutdown();
			if (secondFactory != null) {
				secondFactory.destroy();
			}
			firstFactory.destroy();
		}
	}

	@Test
	void expiresByRedisTtl() throws Exception {
		String key = key();

		assertTrue(adapter.tryAcquire(key, T0, 300L));
		long deadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
		while (Boolean.TRUE.equals(redis.hasKey(key)) && System.nanoTime() < deadline) {
			Thread.sleep(100);
		}

		assertFalse(Boolean.TRUE.equals(redis.hasKey(key)));
		assertTrue(adapter.tryAcquire(key, T0, 300L));
	}

	@Test
	void setsPxTtl() {
		String key = key();

		assertTrue(adapter.tryAcquire(key, T0, 300_000L));
		Long ttl = redis.getExpire(key, java.util.concurrent.TimeUnit.MILLISECONDS);

		assertNotNull(ttl);
		assertTrue(ttl > 0L && ttl <= 300_000L, "ttl=" + ttl);
	}

	private LettuceConnectionFactory standaloneFactory() {
		LettuceConnectionFactory source = (LettuceConnectionFactory) connectionFactory;
		LettuceConnectionFactory factory = new LettuceConnectionFactory(source.getHostName(), source.getPort());
		factory.setShareNativeConnection(false);
		factory.afterPropertiesSet();
		factory.start();
		return factory;
	}

	private static long clientId(StringRedisTemplate template) {
		Object raw = template.execute((RedisCallback<Object>) connection -> ((LettuceConnection) connection)
			.execute("CLIENT", new IntegerOutput<>(ByteArrayCodec.INSTANCE), "ID".getBytes(StandardCharsets.UTF_8)), true);
		if (raw instanceof Number number) {
			return number.longValue();
		}
		if (raw instanceof byte[] bytes) {
			return Long.parseLong(new String(bytes, StandardCharsets.UTF_8));
		}
		throw new IllegalStateException("CLIENT ID type: " + (raw == null ? "null" : raw.getClass().getName()));
	}

	private static String key() {
		return "wiki:burst:cooldown:it:" + UUID.randomUUID();
	}

}
