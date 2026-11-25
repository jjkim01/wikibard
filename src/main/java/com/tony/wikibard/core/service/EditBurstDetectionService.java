package com.tony.wikibard.core.service;

import com.tony.wikibard.core.model.ArticleEdit;
import com.tony.wikibard.core.model.BurstAlert;
import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.BurstLevel;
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
 * 동일 문서가 최근 5분 안에 3회 이상, 서로 다른 편집자 2명 이상으로 수정되면 버스트로 알린다.
 * 여러 언어판이 같은 제목을 고치면 글로벌 속보로 구분하고, 사람 편집이 없는 봇 작업은 알리지 않는다.
 * 임계값 이후 5분은 재알림을 막는다.
 */
public final class EditBurstDetectionService implements DetectEditBurstUseCase {

	static final long WINDOW_MILLIS = 300_000L;

	static final long BURST_THRESHOLD = 3L;

	static final long UNIQUE_EDITOR_THRESHOLD = 2L;

	static final long COOLDOWN_MILLIS = 300_000L;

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
				globalWindowKey(event),
				now,
				from,
				memberOf(event, now),
				event.user(),
				event.wiki(),
				event.bot()));

		long count = counts.edits();
		if (count < BURST_THRESHOLD) {
			return;
		}
		long uniqueUsers = counts.uniqueUsers();
		if (uniqueUsers < UNIQUE_EDITOR_THRESHOLD) {
			return;
		}
		long botCount = counts.botEdits();
		long userCount = Math.max(0L, count - botCount);
		if (userCount == 0) {
			return;
		}
		if (!cooldownPort.tryAcquire(cooldownKey(event), now, COOLDOWN_MILLIS)) {
			return;
		}

		long activeWikis = counts.activeWikis();
		BurstLevel level = activeWikis >= 2 ? BurstLevel.GLOBAL : BurstLevel.LOCAL;
		String stats = "최근 5분 %d회 · 사람 %d · 고유 편집자 %d · 언어 %d"
				.formatted(count, userCount, uniqueUsers, activeWikis);
		String message = "%s 문서=%s, 위키=%s, 최근 5분 편집=%d회 (사람 %d회, 봇 %d회, 고유 편집자 %d명, 참여 언어 %d개), 마지막 편집자=%s, 링크=%s"
				.formatted(prefixOf(level), event.title(), event.wiki(), count, userCount, botCount, uniqueUsers, activeWikis, event.user(), event.url());
		long triggeredAt = clock.millis();
		UUID burstId = UUID.randomUUID();
		boolean queued = burstTaskOutboxPort.saveDetected(
				BurstHistory.detected(
						burstId, event.wiki(), event.title(), level, count, userCount, uniqueUsers, activeWikis,
						Instant.ofEpochMilli(triggeredAt)),
				new BurstTask(event.wiki(), event.title(), count, stats, triggeredAt, burstId));
		notificationPort.sendBurst(new BurstAlert(burstId, event.wiki(), event.title(), level, message, stats));
		if (!queued) {
			notificationPort.updateStatus(event.wiki(), event.title(), BurstSummaryService.STATUS_FAILED);
			notificationPort.updateSummary(event.wiki(), event.title(), stats, 0L);
		}
	}

	private static String prefixOf(BurstLevel level) {
		if (level == BurstLevel.GLOBAL) {
			return "[🚨 위키 글로벌 속보]";
		}
		return "[ℹ️ 위키 속보]";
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

	private static String globalWindowKey(ArticleEdit event) {
		return "wiki:burst:global:" + event.title();
	}

	private static String memberOf(ArticleEdit event, long now) {
		if (event.eventId() != null) {
			return event.eventId();
		}
		return event.user() + "@" + now;
	}

}
