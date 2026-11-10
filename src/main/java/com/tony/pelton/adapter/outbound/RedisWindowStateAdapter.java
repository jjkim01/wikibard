package com.tony.pelton.adapter.outbound;

import com.tony.pelton.core.port.out.WindowStateStorePort;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Redis ZSET으로 슬라이딩 윈도우를 보관한다.
 * 점수는 관측 시각(epochMillis)이고, 멤버는 이벤트 식별자다.
 */
@Component
@Primary
public class RedisWindowStateAdapter implements WindowStateStorePort {

	private static final Duration KEY_TTL = Duration.ofMinutes(10);

	private final StringRedisTemplate redisTemplate;

	public RedisWindowStateAdapter(StringRedisTemplate redisTemplate) {
		this.redisTemplate = redisTemplate;
	}

	@Override
	public void record(String key, long epochMillis, String member) {
		redisTemplate.opsForZSet().add(key, member, (double) epochMillis);
		redisTemplate.expire(key, KEY_TTL);
	}

	@Override
	public long countBetween(String key, long fromEpochMillisInclusive, long toEpochMillisInclusive) {
		redisTemplate.opsForZSet().removeRangeByScore(key, 0, fromEpochMillisInclusive - 1);
		Long count = redisTemplate.opsForZSet()
				.count(key, (double) fromEpochMillisInclusive, (double) toEpochMillisInclusive);
		return count == null ? 0L : count;
	}

}
