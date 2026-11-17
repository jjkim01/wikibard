package com.tony.pelton.adapter.outbound.persistence;

import com.tony.pelton.adapter.support.PeltonMeters;
import com.tony.pelton.core.model.BurstHistory;
import com.tony.pelton.core.model.SummaryOutcome;
import com.tony.pelton.core.model.SummaryStatus;
import com.tony.pelton.core.port.out.BurstHistoryPort;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * 쓰기는 호출마다 짧은 트랜잭션 하나로 끝낸다. 실패하면 로그와 지표만 남기고 삼켜서,
 * 이력 저장소 장애가 Kafka 재시도나 속보 유실로 번지지 않게 한다.
 * 트랜잭션 밖에서 잡아야 롤백 표시가 남지 않으므로 TransactionTemplate을 쓴다.
 */
@Component
public class BurstHistoryJpaAdapter implements BurstHistoryPort {

	private static final Logger log = LoggerFactory.getLogger(BurstHistoryJpaAdapter.class);

	private final BurstHistoryJpaRepository repository;

	private final TransactionTemplate transactionTemplate;

	private final MeterRegistry meterRegistry;

	public BurstHistoryJpaAdapter(
			BurstHistoryJpaRepository repository,
			PlatformTransactionManager transactionManager,
			MeterRegistry meterRegistry) {
		this.repository = repository;
		this.transactionTemplate = new TransactionTemplate(transactionManager);
		this.meterRegistry = meterRegistry;
		PeltonMeters.register(meterRegistry);
	}

	@Override
	public void recordDetected(BurstHistory history) {
		write(PeltonMeters.RECORD_DETECTED, history.id(), () -> {
			repository.save(BurstHistoryEntity.from(history));
			return 1;
		});
	}

	@Override
	public void recordProcessing(UUID id) {
		write(PeltonMeters.RECORD_PROCESSING, id, () -> repository.markProcessing(id, SummaryStatus.PROCESSING));
	}

	@Override
	public void recordSummary(UUID id, SummaryOutcome outcome, String summary, long elapsedMs, Instant summarizedAt) {
		write(PeltonMeters.RECORD_SUMMARY, id, () -> repository.markSummarized(
				id, outcome.finalStatus(), outcome, summary, elapsedMs, summarizedAt));
	}

	@Override
	public List<BurstHistory> findRecent(int limit) {
		return repository.findAllByOrderByDetectedAtDesc(PageRequest.of(0, limit)).stream()
				.map(BurstHistoryEntity::toDomain)
				.toList();
	}

	private void write(String operation, UUID id, Supplier<Integer> statement) {
		try {
			Integer rows = transactionTemplate.execute(status -> statement.get());
			if (rows == null || rows == 0) {
				log.warn("[HISTORY] 갱신할 이력 행이 없습니다. operation={} id={}", operation, id);
			}
		}
		catch (DataAccessException | TransactionException ex) {
			PeltonMeters.historyWriteFailure(meterRegistry, operation);
			log.warn("[HISTORY] 이력을 저장하지 못했습니다. operation={} id={}", operation, id, ex);
		}
	}

}
