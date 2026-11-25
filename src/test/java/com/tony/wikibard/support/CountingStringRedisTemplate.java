package com.tony.wikibard.support;

import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * 템플릿 명령이 지나는 execute 호출을 센다.
 * 파이프라인을 쓰지 않으므로 이 수는 네트워크 왕복 수와 같다.
 */
public class CountingStringRedisTemplate extends StringRedisTemplate {

	private final AtomicInteger calls = new AtomicInteger();

	public CountingStringRedisTemplate(RedisConnectionFactory connectionFactory) {
		super(connectionFactory);
		afterPropertiesSet();
	}

	@Override
	public <T> T execute(RedisCallback<T> action, boolean exposeConnection, boolean pipeline) {
		calls.incrementAndGet();
		return super.execute(action, exposeConnection, pipeline);
	}

	public void reset() {
		calls.set(0);
	}

	public int count() {
		return calls.get();
	}

}
