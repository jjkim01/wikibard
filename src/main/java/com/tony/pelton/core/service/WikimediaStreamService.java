package com.tony.pelton.core.service;

import com.tony.pelton.core.model.WikimediaChangeEvent;
import com.tony.pelton.core.port.in.WikimediaStreamUseCase;
import com.tony.pelton.core.port.out.NotificationPort;
import com.tony.pelton.core.port.out.WindowStateStorePort;

import java.util.concurrent.ConcurrentHashMap;

/**
 * 동일 문서가 최근 5분 안에 10회 이상, 서로 다른 편집자 2명 이상으로 수정되면 버스트로 알린다.
 * 임계값을 넘긴 뒤에는 5분 쿨다운으로 반복 알림을 막는다.
 */
public final class WikimediaStreamService implements WikimediaStreamUseCase {

	static final long WINDOW_MILLIS = 300_000L;

	static final long BURST_THRESHOLD = 10L;

	static final long UNIQUE_EDITOR_THRESHOLD = 2L;

	static final long COOLDOWN_MILLIS = 300_000L;

	private final WindowStateStorePort windowStateStorePort;

	private final NotificationPort notificationPort;

	private final ConcurrentHashMap<String, Long> cooldownUntil = new ConcurrentHashMap<>();

	public WikimediaStreamService(WindowStateStorePort windowStateStorePort, NotificationPort notificationPort) {
		this.windowStateStorePort = windowStateStorePort;
		this.notificationPort = notificationPort;
	}

	@Override
	public void process(WikimediaChangeEvent event) {
		if (event.wiki() == null || event.title() == null) {
			return;
		}

		long now = System.currentTimeMillis();
		long from = now - WINDOW_MILLIS;
		String key = windowKey(event);
		String member = memberOf(event, now);

		windowStateStorePort.record(key, now, member);
		if (event.bot()) {
			windowStateStorePort.record(botWindowKey(event), now, member);
		}
		String userKey = userWindowKey(event);
		windowStateStorePort.record(userKey, now, event.user());

		long count = windowStateStorePort.countBetween(key, from, now);
		if (count < BURST_THRESHOLD) {
			cooldownUntil.computeIfPresent(key, (ignored, until) -> until <= now ? null : until);
			return;
		}
		long uniqueUsers = windowStateStorePort.countBetween(userKey, from, now);
		if (uniqueUsers < UNIQUE_EDITOR_THRESHOLD) {
			return;
		}
		if (!tryAcquireCooldown(key, now)) {
			return;
		}

		long botCount = windowStateStorePort.countBetween(botWindowKey(event), from, now);
		long userCount = Math.max(0L, count - botCount);
		String prefix = userCount == 0
				? "[🤖 위키 봇 대량 작업]"
				: "[🚨 위키피디아 속보 버스트 감지]";
		notificationPort.send(
				"%s 문서=%s, 위키=%s, 최근 5분 편집=%d회 (사람 %d회, 봇 %d회, 고유 편집자 %d명), 마지막 편집자=%s, 링크=%s"
						.formatted(prefix, event.title(), event.wiki(), count, userCount, botCount, uniqueUsers, event.user(), event.url()));
	}

	private boolean tryAcquireCooldown(String key, long now) {
		boolean[] acquired = {false};
		cooldownUntil.compute(key, (ignored, until) -> {
			if (until == null || until <= now) {
				acquired[0] = true;
				return now + COOLDOWN_MILLIS;
			}
			return until;
		});
		return acquired[0];
	}

	private static String windowKey(WikimediaChangeEvent event) {
		return "wiki:burst:" + event.wiki() + ":" + event.title();
	}

	private static String botWindowKey(WikimediaChangeEvent event) {
		return "wiki:burst:bot:" + event.wiki() + ":" + event.title();
	}

	private static String userWindowKey(WikimediaChangeEvent event) {
		return "wiki:burst:users:" + event.wiki() + ":" + event.title();
	}

	private static String memberOf(WikimediaChangeEvent event, long now) {
		if (event.eventId() != null) {
			return event.eventId();
		}
		return event.user() + "@" + now;
	}

}
