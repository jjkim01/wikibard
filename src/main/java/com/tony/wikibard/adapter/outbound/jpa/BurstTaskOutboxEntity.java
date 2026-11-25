package com.tony.wikibard.adapter.outbound.jpa;

import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.model.PendingBurstTask;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.util.UUID;

/**
 * 큐로 아직 발행하지 못한 요약 작업. 발행하면 행을 지운다. created_at은 DB 기본값이라 매핑하지 않는다.
 */
@Entity
@Table(name = "burst_task_outbox")
class BurstTaskOutboxEntity {

	@Id
	@GeneratedValue(strategy = GenerationType.IDENTITY)
	private Long id;

	@Column(name = "burst_id")
	private UUID burstId;

	private String wiki;

	private String title;

	@Column(name = "edit_count", nullable = false)
	private long editCount;

	private String stats;

	@Column(name = "triggered_at", nullable = false)
	private long triggeredAt;

	protected BurstTaskOutboxEntity() {
	}

	static BurstTaskOutboxEntity from(BurstTask task) {
		BurstTaskOutboxEntity entity = new BurstTaskOutboxEntity();
		entity.burstId = task.burstId();
		entity.wiki = task.wiki();
		entity.title = task.title();
		entity.editCount = task.editCount();
		entity.stats = task.stats();
		entity.triggeredAt = task.triggeredAt();
		return entity;
	}

	PendingBurstTask toPending() {
		return new PendingBurstTask(id, new BurstTask(wiki, title, editCount, stats, triggeredAt, burstId));
	}

}
