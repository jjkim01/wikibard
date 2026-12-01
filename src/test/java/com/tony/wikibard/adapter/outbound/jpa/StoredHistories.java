package com.tony.wikibard.adapter.outbound.jpa;

import com.tony.wikibard.core.model.BurstHistory;
import org.springframework.data.domain.Sort;

import java.util.List;

/**
 * 테스트에서 저장된 이력을 감지 시각이 늦은 순으로 읽는다.
 */
final class StoredHistories {

	private StoredHistories() {
	}

	static List<BurstHistory> recent(BurstHistoryJpaRepository repository, int limit) {
		return repository.findAll(Sort.by(Sort.Direction.DESC, "detectedAt")).stream()
				.limit(limit)
				.map(BurstHistoryEntity::toDomain)
				.toList();
	}

}
