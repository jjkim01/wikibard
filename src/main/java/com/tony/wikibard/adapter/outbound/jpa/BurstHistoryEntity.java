package com.tony.wikibard.adapter.outbound.jpa;

import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.BurstLevel;
import com.tony.wikibard.core.model.SummaryOutcome;
import com.tony.wikibard.core.model.SummaryStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.PostLoad;
import jakarta.persistence.PostPersist;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import org.springframework.data.domain.Persistable;

import java.time.Instant;
import java.util.UUID;

/**
 * 식별자를 코어가 정하므로 Persistable로 새 행임을 알려, save가 불필요한 SELECT 없이 INSERT만 하게 한다.
 */
@Entity
@Table(name = "burst_history")
class BurstHistoryEntity implements Persistable<UUID> {

	@Id
	private UUID id;

	@Column(nullable = false)
	private String wiki;

	@Column(nullable = false)
	private String title;

	@Enumerated(EnumType.STRING)
	@Column(nullable = false)
	private BurstLevel level;

	@Column(name = "edit_count", nullable = false)
	private long editCount;

	@Column(name = "human_edit_count", nullable = false)
	private long humanEditCount;

	@Column(name = "unique_editor_count", nullable = false)
	private long uniqueEditorCount;

	@Column(name = "active_wiki_count", nullable = false)
	private long activeWikiCount;

	@Enumerated(EnumType.STRING)
	@Column(name = "summary_status", nullable = false)
	private SummaryStatus summaryStatus;

	@Enumerated(EnumType.STRING)
	@Column(name = "summary_outcome")
	private SummaryOutcome summaryOutcome;

	private String summary;

	@Column(name = "summary_elapsed_ms")
	private Long summaryElapsedMs;

	@Column(name = "summary_attempts", nullable = false)
	private int summaryAttempts;

	@Column(name = "detected_at", nullable = false)
	private Instant detectedAt;

	@Column(name = "summarized_at")
	private Instant summarizedAt;

	@Transient
	private boolean isNew;

	protected BurstHistoryEntity() {
	}

	static BurstHistoryEntity from(BurstHistory history) {
		BurstHistoryEntity entity = new BurstHistoryEntity();
		entity.id = history.id();
		entity.wiki = history.wiki();
		entity.title = history.title();
		entity.level = history.level();
		entity.editCount = history.editCount();
		entity.humanEditCount = history.humanEditCount();
		entity.uniqueEditorCount = history.uniqueEditorCount();
		entity.activeWikiCount = history.activeWikiCount();
		entity.summaryStatus = history.summaryStatus();
		entity.summaryOutcome = history.summaryOutcome();
		entity.summary = history.summary();
		entity.summaryElapsedMs = history.summaryElapsedMs();
		entity.summaryAttempts = history.summaryAttempts();
		entity.detectedAt = history.detectedAt();
		entity.summarizedAt = history.summarizedAt();
		entity.isNew = true;
		return entity;
	}

	BurstHistory toDomain() {
		return new BurstHistory(id, wiki, title, level, editCount, humanEditCount, uniqueEditorCount,
				activeWikiCount, summaryStatus, summaryOutcome, summary, summaryElapsedMs, summaryAttempts,
				detectedAt, summarizedAt);
	}

	@Override
	public UUID getId() {
		return id;
	}

	@Override
	public boolean isNew() {
		return isNew;
	}

	@PostPersist
	@PostLoad
	void markNotNew() {
		this.isNew = false;
	}

}
