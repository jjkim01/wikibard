package com.tony.wikibard.adapter.outbound.jpa;

import com.tony.wikibard.core.model.SummaryOutcome;
import com.tony.wikibard.core.model.SummaryStatus;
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
			   set e.summaryStatus = :to
			 where e.id = :id and e.summaryStatus = :from and e.summaryAttempts < :attemptLimit
			""")
	int claimRetry(
			@Param("id") UUID id,
			@Param("from") SummaryStatus from,
			@Param("to") SummaryStatus to,
			@Param("attemptLimit") int attemptLimit);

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
