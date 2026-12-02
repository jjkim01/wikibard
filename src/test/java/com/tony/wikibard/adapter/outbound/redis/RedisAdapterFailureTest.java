package com.tony.wikibard.adapter.outbound.redis;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import com.tony.wikibard.core.port.out.WindowCounts;
import com.tony.wikibard.core.port.out.WindowObservation;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Redis가 실패하면 어댑터가 예외 대신 판정을 건너뛰는 값을 돌려주는지 확인한다.
 * 예외가 Kafka 편집 이벤트 큐의 처리까지 올라가면 재시도 동안 공과 소리도 멈추기 때문이다.
 */
class RedisAdapterFailureTest {

	private MeterRegistry registry;

	private FailingTemplate template;

	@BeforeEach
	void setUp() {
		registry = new SimpleMeterRegistry();
		WikibardMeters.register(registry, List.of());
		template = new FailingTemplate();
	}

	@Test
	void windowFailureSkipsTheJudgmentInsteadOfThrowing() {
		RedisWindowStateAdapter adapter = new RedisWindowStateAdapter(template, registry);

		WindowCounts counts = adapter.observe(
				new WindowObservation("a", "b", "u", 1_000L, 0L, "m", "ann", false));

		assertEquals(new WindowCounts(0L, 0L, 0L), counts);
		assertEquals(1.0, failures(WikibardMeters.WINDOW_OBSERVE));
		assertEquals(0.0, failures(WikibardMeters.COOLDOWN_ACQUIRE));
	}

	@Test
	void cooldownFailureDoesNotOpenACard() {
		RedisCooldownAdapter adapter = new RedisCooldownAdapter(template, registry);

		assertFalse(adapter.tryAcquire("k", 1_000L, 600_000L));
		assertEquals(1.0, failures(WikibardMeters.COOLDOWN_ACQUIRE));
		assertEquals(0.0, failures(WikibardMeters.WINDOW_OBSERVE));
	}

	@Test
	void otherFailuresStillPropagate() {
		template.failure.set(new IllegalStateException("not a Redis access failure"));
		RedisCooldownAdapter adapter = new RedisCooldownAdapter(template, registry);

		assertThrows(IllegalStateException.class,
				() -> adapter.tryAcquire("k", 1_000L, 600_000L));
		assertEquals(0.0, failures(WikibardMeters.COOLDOWN_ACQUIRE));
	}

	private double failures(String operation) {
		return registry.get(WikibardMeters.REDIS_FAILURES).tag(WikibardMeters.TAG_OPERATION, operation).counter().count();
	}

	/** 스크립트 실행마다 정해 둔 예외를 던진다. 연결 팩토리 없이 쓴다. */
	private static final class FailingTemplate extends StringRedisTemplate {

		private final AtomicReference<RuntimeException> failure =
				new AtomicReference<>(new RedisConnectionFailureException("Redis is down"));

		@Override
		public <T> T execute(RedisScript<T> script, List<String> keys, Object... args) {
			throw failure.get();
		}

	}

}
