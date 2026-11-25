package com.tony.wikibard.support;

import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.model.PendingBurstTask;
import com.tony.wikibard.core.port.out.BurstTaskOutboxPort;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 메모리에서 동작하는 아웃박스. 저장한 이력과 작업을 기록하고, 발행 대기 목록을 저장 순서대로 돌려준다.
 */
public class InMemoryBurstTaskOutboxAdapter implements BurstTaskOutboxPort {

	private final List<BurstHistory> detected = new ArrayList<>();

	private final List<BurstTask> tasks = new ArrayList<>();

	private final Map<Long, BurstTask> pending = new LinkedHashMap<>();

	private long nextId = 1L;

	private boolean accepting = true;

	/**
	 * 이후 저장을 모두 실패(false)로 처리한다. DB 장애를 흉내 낸다.
	 */
	public void rejectWrites() {
		accepting = false;
	}

	/**
	 * saveDetected로 저장된 이력.
	 */
	public List<BurstHistory> detected() {
		return detected;
	}

	/**
	 * 지금까지 저장한 모든 작업. 발행해서 지운 것도 남는다.
	 */
	public List<BurstTask> tasks() {
		return tasks;
	}

	public int pendingCount() {
		return pending.size();
	}

	@Override
	public boolean saveDetected(BurstHistory history, BurstTask task) {
		if (!accepting) {
			return false;
		}
		detected.add(history);
		store(task);
		return true;
	}

	@Override
	public boolean save(BurstTask task) {
		if (!accepting) {
			return false;
		}
		store(task);
		return true;
	}

	@Override
	public List<PendingBurstTask> findPending(int limit) {
		return pending.entrySet().stream()
				.limit(limit)
				.map(entry -> new PendingBurstTask(entry.getKey(), entry.getValue()))
				.toList();
	}

	@Override
	public void removePublished(long id) {
		pending.remove(id);
	}

	private void store(BurstTask task) {
		tasks.add(task);
		pending.put(nextId++, task);
	}

}
