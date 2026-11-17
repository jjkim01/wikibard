package com.tony.pelton.adapter.outbound.persistence;

import com.tony.pelton.core.model.SummaryOutcome;
import com.tony.pelton.core.model.SummaryStatus;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

interface BurstHistoryJpaRepository extends JpaRepository<BurstHistoryEntity, UUID> {

	List<BurstHistoryEntity> findAllByOrderByDetectedAtDesc(Pageable pageable);

	@Modifying
	@Query("""
			update BurstHistoryEntity e
			   set e.summaryStatus = :status, e.summaryAttempts = e.summaryAttempts + 1
			 where e.id = :id
			""")
	int markProcessing(@Param("id") UUID id, @Param("status") SummaryStatus status);

	@Modifying
	@Query("""
			update BurstHistoryEntity e
			   set e.summaryStatus = :status, e.summaryOutcome = :outcome, e.summary = :summary,
			       e.summaryElapsedMs = :elapsedMs, e.summarizedAt = :summarizedAt
			 where e.id = :id
			""")
	int markSummarized(
			@Param("id") UUID id,
			@Param("status") SummaryStatus status,
			@Param("outcome") SummaryOutcome outcome,
			@Param("summary") String summary,
			@Param("elapsedMs") long elapsedMs,
			@Param("summarizedAt") Instant summarizedAt);

}
