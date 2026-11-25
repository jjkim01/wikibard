package com.tony.wikibard.core.port.in;

import com.tony.wikibard.core.model.BurstHistory;

import java.util.List;

/**
 * 저장된 속보 이력을 조회하는 인바운드 유스케이스.
 */
public interface BurstHistoryQueryUseCase {

	int DEFAULT_LIMIT = 20;

	int MAX_LIMIT = 100;

	/**
	 * 감지 시각이 늦은 순으로 최대 limit건을 돌려준다. limit은 1 이상 {@code MAX_LIMIT} 이하로 보정한다.
	 */
	List<BurstHistory> recent(int limit);

}
