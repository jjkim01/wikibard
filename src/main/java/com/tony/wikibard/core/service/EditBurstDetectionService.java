package com.tony.wikibard.core.service;

import com.tony.wikibard.core.model.ArticleEdit;
import com.tony.wikibard.core.model.BurstAlert;
import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.BurstStats;
import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.port.in.DetectEditBurstUseCase;
import com.tony.wikibard.core.port.out.BurstNotificationPort;
import com.tony.wikibard.core.port.out.BurstTaskOutboxPort;
import com.tony.wikibard.core.port.out.CooldownPort;
import com.tony.wikibard.core.port.out.EditBroadcastPort;
import com.tony.wikibard.core.port.out.WindowCounts;
import com.tony.wikibard.core.port.out.WindowObservation;
import com.tony.wikibard.core.port.out.WindowStateStorePort;

import java.time.Clock;
import java.time.Instant;
import java.util.UUID;

/**
 * 같은 문서를 최근 10분 안에 사람 2명 이상이 3번 이상 편집하면 속보로 알린다.
 * 봇 편집은 편집 수에도 편집자 수에도 세지 않는다. 사람 한 명의 편집을 봇이 되돌리는 식의 움직임을 걸러 내기 위해서다.
 * 속보는 언어판별 문서(위키와 제목) 단위로 판정한다. 알린 뒤 10분은 같은 문서를 다시 알리지 않는다.
 * 쿨다운을 창과 같은 길이로 두어, 창에 남아 있는 같은 편집들로 다시 알리지 않게 한다.
 */
public final class EditBurstDetectionService implements DetectEditBurstUseCase {

	static final long WINDOW_MILLIS = 600_000L;

	static final long HUMAN_EDIT_THRESHOLD = 3L;

	static final long HUMAN_EDITOR_THRESHOLD = 2L;

	static final long COOLDOWN_MILLIS = 600_000L;

	private final WindowStateStorePort windowStateStorePort;

	private final CooldownPort cooldownPort;

	private final BurstNotificationPort notificationPort;

	private final BurstTaskOutboxPort burstTaskOutboxPort;

	private final EditBroadcastPort editBroadcastPort;

	private final Clock clock;

	public EditBurstDetectionService(
			WindowStateStorePort windowStateStorePort,
			CooldownPort cooldownPort,
			BurstNotificationPort notificationPort,
			BurstTaskOutboxPort burstTaskOutboxPort,
			EditBroadcastPort editBroadcastPort,
			Clock clock) {
		this.windowStateStorePort = windowStateStorePort;
		this.cooldownPort = cooldownPort;
		this.notificationPort = notificationPort;
		this.burstTaskOutboxPort = burstTaskOutboxPort;
		this.editBroadcastPort = editBroadcastPort;
		this.clock = clock;
	}

	@Override
	public void detect(ArticleEdit event) {
		editBroadcastPort.broadcast(event);
		if (event.wiki() == null || event.title() == null) {
			return;
		}

		long now = clock.millis();
		long from = now - WINDOW_MILLIS;
		String key = windowKey(event);
		WindowCounts counts = windowStateStorePort.observe(new WindowObservation(
				key,
				botWindowKey(event),
				userWindowKey(event),
				now,
				from,
				memberOf(event, now),
				event.user(),
				event.bot()));

		long count = counts.edits();
		long botCount = counts.botEdits();
		long userCount = Math.max(0L, count - botCount);
		if (userCount < HUMAN_EDIT_THRESHOLD) {
			return;
		}
		long uniqueUsers = counts.uniqueHumanEditors();
		if (uniqueUsers < HUMAN_EDITOR_THRESHOLD) {
			return;
		}
		if (!cooldownPort.tryAcquire(cooldownKey(event), now, COOLDOWN_MILLIS)) {
			return;
		}

		String stats = BurstStats.format(count, userCount, uniqueUsers);
		String message = "[ℹ️ 위키 속보] 문서=%s, 위키=%s, 최근 10분 편집=%d회 (사람 %d회, 봇 %d회, 고유 편집자 %d명), 마지막 편집자=%s, 링크=%s"
				.formatted(event.title(), event.wiki(), count, userCount, botCount, uniqueUsers, event.user(), event.url());
		long triggeredAt = clock.millis();
		UUID burstId = UUID.randomUUID();
		boolean queued = burstTaskOutboxPort.saveDetected(
				BurstHistory.detected(
						burstId, event.wiki(), event.title(), count, userCount, uniqueUsers,
						Instant.ofEpochMilli(triggeredAt)),
				new BurstTask(event.wiki(), event.title(), count, stats, triggeredAt, burstId));
		notificationPort.sendBurst(new BurstAlert(burstId, event.wiki(), event.title(), message, stats));
		if (!queued) {
			notificationPort.updateStatus(event.wiki(), event.title(), BurstSummaryService.STATUS_FAILED);
			notificationPort.updateSummary(event.wiki(), event.title(), stats, 0L);
		}
	}

	private static String cooldownKey(ArticleEdit event) {
		return "wiki:burst:cooldown:" + event.wiki() + ":" + event.title();
	}

	private static String windowKey(ArticleEdit event) {
		return "wiki:burst:" + event.wiki() + ":" + event.title();
	}

	private static String botWindowKey(ArticleEdit event) {
		return "wiki:burst:bot:" + event.wiki() + ":" + event.title();
	}

	private static String userWindowKey(ArticleEdit event) {
		return "wiki:burst:users:" + event.wiki() + ":" + event.title();
	}

	private static String memberOf(ArticleEdit event, long now) {
		if (event.eventId() != null) {
			return event.eventId();
		}
		return event.user() + "@" + now;
	}

}
