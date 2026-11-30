package com.tony.wikibard.adapter.outbound.redis;

import com.tony.wikibard.core.port.out.RateLimitPort;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Redis INCR과 만료로 고정 창 요청 수를 센다. 세기와 만료 설정을 한 스크립트로 묶어, 만료 없는 키가 남지 않게 한다.
 */
@Component
public class RedisRateLimitAdapter implements RateLimitPort {

	private static final String KEY_PREFIX = "wiki:ratelimit:";

	private final StringRedisTemplate redisTemplate;

	private final DefaultRedisScript<Long> count = countScript();

	public RedisRateLimitAdapter(StringRedisTemplate redisTemplate) {
		this.redisTemplate = redisTemplate;
	}

	@Override
	public boolean tryAcquire(String key, int limit, long windowMillis) {
		Long current = redisTemplate.execute(count, List.of(KEY_PREFIX + key), Long.toString(windowMillis));
		return current != null && current <= limit;
	}

	private static DefaultRedisScript<Long> countScript() {
		DefaultRedisScript<Long> script = new DefaultRedisScript<>();
		script.setResultType(Long.class);
		script.setLocation(new ClassPathResource("redis/rate_limit.lua"));
		return script;
	}

}
