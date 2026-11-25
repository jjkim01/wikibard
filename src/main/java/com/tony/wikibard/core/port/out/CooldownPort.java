package com.tony.wikibard.core.port.out;

/**
 * 같은 문서의 속보를 일정 시간 다시 알리지 않게 막는 아웃바운드 포트.
 */
public interface CooldownPort {

	/**
	 * now 기준으로 쿨다운이 열려 있으면 until = now + ttlMillis로 잡고 true를 반환한다.
	 * 이미 잡혀 있고 until이 now보다 크면 false를 반환한다.
	 */
	boolean tryAcquire(String key, long nowEpochMillis, long ttlMillis);

}
