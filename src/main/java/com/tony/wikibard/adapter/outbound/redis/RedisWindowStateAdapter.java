package com.tony.wikibard.adapter.outbound.redis;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import com.tony.wikibard.core.port.out.WindowCounts;
import com.tony.wikibard.core.port.out.WindowObservation;
import com.tony.wikibard.core.port.out.WindowStateStorePort;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

/**
 * Redis ZSET으로 슬라이딩 윈도우를 보관한다.
 * 점수는 관측 시각(epochMillis)이고, 멤버는 이벤트 식별자다.
 *
 * <p>Redis가 응답하지 않으면 편집 0건으로 돌려줘 이 편집의 속보 판정만 건너뛴다. 예외를 던지면 Kafka 편집 이벤트
 * 큐의 처리가 재시도하며 멈추고, 그동안 같은 처리 안에서 나가는 공과 소리도 함께 멈춘다.
 */
@Component
public class RedisWindowStateAdapter implements WindowStateStorePort {

	private static final Logger log = LoggerFactory.getLogger(RedisWindowStateAdapter.class);

	private static final Duration KEY_TTL = Duration.ofMinutes(15);

	private static final long KEY_TTL_MILLIS = KEY_TTL.toMillis();

	private static final WindowCounts NOT_OBSERVED = new WindowCounts(0L, 0L, 0L);

	private final StringRedisTemplate redisTemplate;

	private final MeterRegistry meterRegistry;

	private final DefaultRedisScript<List> windowObserve = windowScript();

	public RedisWindowStateAdapter(StringRedisTemplate redisTemplate, MeterRegistry meterRegistry) {
		this.redisTemplate = redisTemplate;
		this.meterRegistry = meterRegistry;
	}

	@Override
	public WindowCounts observe(WindowObservation observation) {
		List<Object> raw;
		try {
			raw = redisTemplate.execute(
					windowObserve,
					List.of(observation.articleKey(), observation.botKey(), observation.userKey()),
					Long.toString(observation.nowEpochMillis()),
					Long.toString(observation.fromEpochMillisInclusive()),
					observation.member(),
					observation.user(),
					observation.bot() ? "1" : "0",
					Long.toString(KEY_TTL_MILLIS));
		}
		catch (DataAccessException ex) {
			WikibardMeters.redisFailure(meterRegistry, WikibardMeters.WINDOW_OBSERVE);
			log.warn("[REDIS] 윈도우를 갱신하지 못해 이 편집의 속보 판정을 건너뜁니다. cause={}", ex.getClass().getSimpleName());
			return NOT_OBSERVED;
		}
		return new WindowCounts(asLong(raw, 0), asLong(raw, 1), asLong(raw, 2));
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
