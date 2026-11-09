package com.tony.pelton.core.port.out;

/**
 * 슬라이딩 윈도우 상태를 저장하고 구간 건수를 조회하는 아웃바운드 포트.
 */
public interface WindowStateStorePort {

	void record(String key, long epochMillis, String member);

	long countBetween(String key, long fromEpochMillisInclusive, long toEpochMillisInclusive);

}
