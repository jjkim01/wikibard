package com.tony.wikibard.core.port.out;

/**
 * 편집 한 건을 세 개의 슬라이딩 윈도우에 기록하고 세는 데 필요한 값.
 */
public record WindowObservation(
		String articleKey,
		String botKey,
		String userKey,
		long nowEpochMillis,
		long fromEpochMillisInclusive,
		String member,
		String user,
		boolean bot) {
}
