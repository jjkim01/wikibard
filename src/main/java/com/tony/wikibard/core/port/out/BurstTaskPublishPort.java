package com.tony.wikibard.core.port.out;

import com.tony.wikibard.core.model.BurstTask;

import java.util.concurrent.CompletableFuture;

/**
 * 속보 요약 작업을 외부 큐로 넘기는 아웃바운드 포트.
 * 반환된 future는 큐에 넣는 데 실패하면 예외로 완료된다.
 */
public interface BurstTaskPublishPort {

	CompletableFuture<Void> publish(BurstTask task);

}
