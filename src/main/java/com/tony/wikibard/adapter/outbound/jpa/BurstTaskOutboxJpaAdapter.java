package com.tony.wikibard.adapter.outbound.jpa;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.model.PendingBurstTask;
import com.tony.wikibard.core.model.SummaryOutcome;
import com.tony.wikibard.core.port.out.BurstTaskOutboxPort;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;

/**
 * 이력 행과 작업 행을 한 트랜잭션으로 저장한다. 저장에 실패하면 로그와 지표만 남기고 false를 돌려주며,
 * 호출한 쪽이 편집 횟수 문구 폴백으로 이어 간다. 트랜잭션 밖에서 잡아야 롤백 표시가 남지 않으므로 TransactionTemplate을 쓴다.
 */
@Component
public class BurstTaskOutboxJpaAdapter implements BurstTaskOutboxPort {

	private static final Logger log = LoggerFactory.getLogger(BurstTaskOutboxJpaAdapter.class);

	private final BurstHistoryJpaRepository historyRepository;

	private final BurstTaskOutboxJpaRepository outboxRepository;

	private final TransactionTemplate transactionTemplate;

	private final MeterRegistry meterRegistry;

	public BurstTaskOutboxJpaAdapter(
			BurstHistoryJpaRepository historyRepository,
			BurstTaskOutboxJpaRepository outboxRepository,
			PlatformTransactionManager transactionManager,
			MeterRegistry meterRegistry) {
		this.historyRepository = historyRepository;
		this.outboxRepository = outboxRepository;
		this.transactionTemplate = new TransactionTemplate(transactionManager);
		this.meterRegistry = meterRegistry;
	}

	@Override
	public boolean saveDetected(BurstHistory history, BurstTask task) {
		return store(WikibardMeters.RECORD_DETECTED, task, () -> {
			historyRepository.save(BurstHistoryEntity.from(history));
			outboxRepository.save(BurstTaskOutboxEntity.from(task));
		});
	}

	@Override
	public boolean save(BurstTask task) {
		return store(WikibardMeters.OUTBOX_SAVE, task, () -> outboxRepository.save(BurstTaskOutboxEntity.from(task)));
	}

	@Override
	public List<PendingBurstTask> findPending(int limit) {
		return outboxRepository.findAllByOrderByIdAsc(PageRequest.of(0, limit)).stream()
				.map(BurstTaskOutboxEntity::toPending)
				.toList();
	}

	@Override
	public void removePublished(long id) {
		outboxRepository.deleteById(id);
	}

	private boolean store(String operation, BurstTask task, Runnable statements) {
		try {
			transactionTemplate.executeWithoutResult(status -> statements.run());
			return true;
		}
		catch (DataAccessException | TransactionException ex) {
			WikibardMeters.historyWriteFailure(meterRegistry, operation);
			WikibardMeters.outcome(meterRegistry, SummaryOutcome.STATS_PUBLISH_FAILED.value());
			log.warn("[OUTBOX] 요약 작업을 저장하지 못했습니다. operation={} burstId={}", operation, task.burstId(), ex);
			return false;
		}
	}

}
