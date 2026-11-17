package com.tony.pelton.core.service;

import com.tony.pelton.core.model.BurstHistory;
import com.tony.pelton.core.port.in.BurstHistoryQueryUseCase;
import com.tony.pelton.core.port.out.BurstHistoryPort;

import java.util.List;

public final class BurstHistoryQueryService implements BurstHistoryQueryUseCase {

	private final BurstHistoryPort burstHistoryPort;

	public BurstHistoryQueryService(BurstHistoryPort burstHistoryPort) {
		this.burstHistoryPort = burstHistoryPort;
	}

	@Override
	public List<BurstHistory> recent(int limit) {
		return burstHistoryPort.findRecent(Math.min(Math.max(limit, 1), MAX_LIMIT));
	}

}
