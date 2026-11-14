package com.tony.pelton.adapter.outbound;

import com.tony.pelton.core.port.out.WindowCounts;
import com.tony.pelton.core.port.out.WindowObservation;
import com.tony.pelton.core.port.out.WindowStateStorePort;
import org.springframework.context.annotation.Primary;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

/**
 * Redis ZSET으로 슬라이딩 윈도우를 보관한다.
 * 점수는 관측 시각(epochMillis)이고, 멤버는 이벤트 식별자다.
 */
@Component
@Primary
public class RedisWindowStateAdapter implements WindowStateStorePort {

	private static final Duration KEY_TTL = Duration.ofMinutes(10);

	private static final long KEY_TTL_MILLIS = KEY_TTL.toMillis();

	private final StringRedisTemplate redisTemplate;

	private final DefaultRedisScript<List> windowObserve = windowScript();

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

	@Override
	public WindowCounts observe(WindowObservation observation) {
		List<Object> raw = redisTemplate.execute(
				windowObserve,
				List.of(observation.articleKey(), observation.botKey(), observation.userKey(), observation.globalKey()),
				Long.toString(observation.nowEpochMillis()),
				Long.toString(observation.fromEpochMillisInclusive()),
				observation.member(),
				observation.user(),
				observation.wiki(),
				observation.bot() ? "1" : "0",
				Long.toString(KEY_TTL_MILLIS));
		return new WindowCounts(asLong(raw, 0), asLong(raw, 1), asLong(raw, 2), asLong(raw, 3));
	}

	@SuppressWarnings({"rawtypes", "unchecked"})
	private static DefaultRedisScript<List> windowScript() {
		DefaultRedisScript script = new DefaultRedisScript();
		script.setResultType(List.class);
		script.setLocation(new ClassPathResource("redis/window_observe.lua"));
		return script;
	}

	private static long asLong(List<?> values, int index) {
		Object value = values.get(index);
		if (value instanceof Number number) {
			return number.longValue();
		}
		return Long.parseLong(String.valueOf(value));
	}

}
