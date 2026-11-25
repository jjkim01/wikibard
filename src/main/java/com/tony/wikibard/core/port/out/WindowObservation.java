package com.tony.wikibard.core.port.out;

/**
 * 편집 한 건을 네 개의 슬라이딩 윈도우에 기록하고 세는 데 필요한 값.
 */
public record WindowObservation(
		String articleKey,
		String botKey,
		String userKey,
		String globalKey,
		long nowEpochMillis,
		long fromEpochMillisInclusive,
		String member,
		String user,
		String wiki,
		boolean bot) {
}
