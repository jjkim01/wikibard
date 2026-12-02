package com.tony.wikibard.adapter.outbound.redis;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import com.tony.wikibard.core.port.out.CooldownPort;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * SET NX PX로 쿨다운을 잡는다. 값에는 앱 시계 기준 until을 넣어, 키가 남아 있어도 until이 지나면 다시 연다.
 *
 * <p>Redis가 응답하지 않으면 쿨다운을 잡지 못한 것으로 보고 카드를 띄우지 않는다. 반대로 잡은 것으로 보면
 * 장애 중이나 복구 직후에 같은 문서의 카드가 겹칠 수 있다. 예외를 던지면 Kafka 편집 이벤트 큐의 처리가 재시도하며
 * 같은 편집을 다시 방송하므로 여기서 흡수한다.
 */
@Component
public class RedisCooldownAdapter implements CooldownPort {

	private static final Logger log = LoggerFactory.getLogger(RedisCooldownAdapter.class);

	private final StringRedisTemplate redisTemplate;

	private final MeterRegistry meterRegistry;

	private final DefaultRedisScript<Long> acquire = cooldownScript();

	public RedisCooldownAdapter(StringRedisTemplate redisTemplate, MeterRegistry meterRegistry) {
		this.redisTemplate = redisTemplate;
		this.meterRegistry = meterRegistry;
	}

	@Override
	public boolean tryAcquire(String key, long nowEpochMillis, long ttlMillis) {
		try {
			Long acquired = redisTemplate.execute(
					acquire,
					List.of(key),
					Long.toString(nowEpochMillis),
					Long.toString(ttlMillis));
			return Long.valueOf(1L).equals(acquired);
		}
		catch (DataAccessException ex) {
			WikibardMeters.redisFailure(meterRegistry, WikibardMeters.COOLDOWN_ACQUIRE);
			log.warn("[REDIS] 쿨다운을 확인하지 못해 카드를 띄우지 않습니다. cause={}", ex.getClass().getSimpleName());
			return false;
		}
	}

	private static DefaultRedisScript<Long> cooldownScript() {
		DefaultRedisScript<Long> script = new DefaultRedisScript<>();
		script.setResultType(Long.class);
		script.setLocation(new ClassPathResource("redis/cooldown_acquire.lua"));
		return script;
	}

}
