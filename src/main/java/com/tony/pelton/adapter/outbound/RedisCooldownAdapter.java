package com.tony.pelton.adapter.outbound;

import com.tony.pelton.core.port.out.CooldownPort;
import org.springframework.context.annotation.Primary;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * SET NX PX로 쿨다운을 잡는다. 값에는 앱 시계 기준 until을 넣어, 키가 남아 있어도 until이 지나면 다시 연다.
 */
@Component
@Primary
public class RedisCooldownAdapter implements CooldownPort {

	private final StringRedisTemplate redisTemplate;

	private final DefaultRedisScript<Long> acquire = cooldownScript();

	public RedisCooldownAdapter(StringRedisTemplate redisTemplate) {
		this.redisTemplate = redisTemplate;
	}

	@Override
	public boolean tryAcquire(String key, long nowEpochMillis, long ttlMillis) {
		Long acquired = redisTemplate.execute(
				acquire,
				List.of(key),
				Long.toString(nowEpochMillis),
				Long.toString(ttlMillis));
		return Long.valueOf(1L).equals(acquired);
	}

	private static DefaultRedisScript<Long> cooldownScript() {
		DefaultRedisScript<Long> script = new DefaultRedisScript<>();
		script.setResultType(Long.class);
		script.setLocation(new ClassPathResource("redis/cooldown_acquire.lua"));
		return script;
	}

}
