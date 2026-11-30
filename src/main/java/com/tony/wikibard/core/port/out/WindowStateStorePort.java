package com.tony.wikibard.core.port.out;

/**
 * 슬라이딩 윈도우 상태를 저장하고 구간 건수를 조회하는 아웃바운드 포트.
 */
public interface WindowStateStorePort {

	/**
	 * 편집 한 건을 세 개의 윈도우에 기록하고, 같은 시각 기준으로 센 건수를 돌려준다.
	 * 기록과 집계는 하나의 원자적 연산이어야 한다.
	 */
	WindowCounts observe(WindowObservation observation);

}
