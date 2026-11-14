package com.tony.pelton.core.port.out;

/**
 * 슬라이딩 윈도우 상태를 저장하고 구간 건수를 조회하는 아웃바운드 포트.
 */
public interface WindowStateStorePort {

	void record(String key, long epochMillis, String member);

	long countBetween(String key, long fromEpochMillisInclusive, long toEpochMillisInclusive);

	/**
	 * 네 키를 기록한 뒤 같은 시각 기준으로 센다.
	 * 이 기본 구현은 명령을 나누어 호출하므로 원자적이지 않다.
	 */
	default WindowCounts observe(WindowObservation observation) {
		record(observation.articleKey(), observation.nowEpochMillis(), observation.member());
		if (observation.bot()) {
			record(observation.botKey(), observation.nowEpochMillis(), observation.member());
		}
		record(observation.userKey(), observation.nowEpochMillis(), observation.user());
		record(observation.globalKey(), observation.nowEpochMillis(), observation.wiki());
		long from = observation.fromEpochMillisInclusive();
		long now = observation.nowEpochMillis();
		return new WindowCounts(
				countBetween(observation.articleKey(), from, now),
				countBetween(observation.userKey(), from, now),
				countBetween(observation.botKey(), from, now),
				countBetween(observation.globalKey(), from, now));
	}

}
