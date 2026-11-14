package com.tony.pelton.adapter.outbound;

import com.tony.pelton.core.port.out.CooldownPort;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;

/**
 * 프로세스 메모리에서 쿨다운을 잡는다. until이 now보다 작거나 같으면 다시 연다.
 */
@Component
public class InMemoryCooldownAdapter implements CooldownPort {

	private final ConcurrentHashMap<String, Long> untilByKey = new ConcurrentHashMap<>();

	@Override
	public boolean tryAcquire(String key, long nowEpochMillis, long ttlMillis) {
		boolean[] acquired = {false};
		untilByKey.compute(key, (ignored, until) -> {
			if (until == null || until <= nowEpochMillis) {
				acquired[0] = true;
				return nowEpochMillis + ttlMillis;
			}
			return until;
		});
		return acquired[0];
	}

}
