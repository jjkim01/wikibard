package com.tony.pelton.core.port.out;

import com.tony.pelton.core.model.BurstTask;

/**
 * 속보 요약 작업을 외부 큐로 넘기는 아웃바운드 포트.
 */
public interface BurstTaskPublishPort {

	void publish(BurstTask task);

}
