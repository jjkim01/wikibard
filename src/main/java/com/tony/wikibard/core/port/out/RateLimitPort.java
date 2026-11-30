package com.tony.wikibard.core.port.out;

/**
 * 같은 키로 들어오는 요청 수를 세는 아웃바운드 포트.
 */
public interface RateLimitPort {

	/**
	 * key로 들어온 요청을 하나 세고, 처음 센 시점부터 windowMillis 안에서 limit번 이하이면 true를 돌려준다.
	 */
	boolean tryAcquire(String key, int limit, long windowMillis);

}
