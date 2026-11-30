package com.tony.wikibard.support;

import com.tony.wikibard.core.port.out.RateLimitPort;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 외부 Redis 없이 키별 요청 수를 센다. 창 만료는 흉내 내지 않는다.
 */
public class InMemoryRateLimitAdapter implements RateLimitPort {

	private final Map<String, Integer> counts = new ConcurrentHashMap<>();

	@Override
	public boolean tryAcquire(String key, int limit, long windowMillis) {
		return counts.merge(key, 1, Integer::sum) <= limit;
	}

}
