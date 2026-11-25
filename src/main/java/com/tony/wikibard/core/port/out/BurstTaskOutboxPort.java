package com.tony.wikibard.core.port.out;

import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.model.PendingBurstTask;

import java.util.List;

/**
 * 요약 작업을 큐로 발행하기 전에 DB에 먼저 남기는 아웃박스 아웃바운드 포트.
 * 감지한 속보의 이력과 요약 작업은 한 트랜잭션으로 저장해, 둘 중 하나만 남는 일이 없게 한다.
 * 저장 쪽은 실패를 예외 대신 false로 알리고, 읽기와 삭제는 실패를 예외로 전달한다.
 */
public interface BurstTaskOutboxPort {

	/**
	 * 속보 이력(요약 대기 상태)과 요약 작업을 한 트랜잭션으로 저장한다.
	 *
	 * @return 둘 다 저장했으면 true. 저장하지 못하면 둘 다 남기지 않고 false
	 */
	boolean saveDetected(BurstHistory history, BurstTask task);

	/**
	 * 이력은 건드리지 않고 요약 작업만 저장한다. 수동 재시도에 쓴다.
	 *
	 * @return 저장했으면 true, 못했으면 false
	 */
	boolean save(BurstTask task);

	/**
	 * 아직 발행하지 못한 작업을 저장한 순서대로 최대 limit건 돌려준다.
	 */
	List<PendingBurstTask> findPending(int limit);

	/**
	 * 큐로 발행을 마친 작업을 아웃박스에서 지운다. 이미 없는 행이면 아무 일도 하지 않는다.
	 */
	void removePublished(long id);

}
