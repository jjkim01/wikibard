package com.tony.pelton.core.service;

import com.tony.pelton.core.model.WikimediaChangeEvent;
import com.tony.pelton.core.port.in.WikimediaStreamUseCase;
import com.tony.pelton.core.port.out.ArticleSummaryPort;
import com.tony.pelton.core.port.out.ArticleSummaryResult;
import com.tony.pelton.core.port.out.NotificationPort;
import com.tony.pelton.core.port.out.WindowStateStorePort;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;

/**
 * 동일 문서가 최근 5분 안에 3회 이상, 서로 다른 편집자 2명 이상으로 수정되면 버스트로 알린다.
 * 여러 언어판이 같은 제목을 고치면 글로벌 속보로 구분하고, 사람 편집이 없는 봇 작업은 알리지 않는다.
 * 임계값 이후 5분은 재알림을 막는다.
 */
public final class WikimediaStreamService implements WikimediaStreamUseCase {

	private static final Logger log = System.getLogger(WikimediaStreamService.class.getName());

	static final long WINDOW_MILLIS = 300_000L;

	static final long BURST_THRESHOLD = 3L;

	static final long UNIQUE_EDITOR_THRESHOLD = 2L;

	static final long COOLDOWN_MILLIS = 300_000L;

	private final WindowStateStorePort windowStateStorePort;

	private final NotificationPort notificationPort;

	private final ArticleSummaryPort articleSummaryPort;

	private final Executor executor;

	private final ConcurrentHashMap<String, Long> cooldownUntil = new ConcurrentHashMap<>();

	public WikimediaStreamService(WindowStateStorePort windowStateStorePort, NotificationPort notificationPort) {
		this(windowStateStorePort, notificationPort, (wiki, title, editCount, recentComments, cumulativeDiffText) -> "", ForkJoinPool.commonPool());
	}

	public WikimediaStreamService(
			WindowStateStorePort windowStateStorePort,
			NotificationPort notificationPort,
			Executor executor) {
		this(windowStateStorePort, notificationPort, (wiki, title, editCount, recentComments, cumulativeDiffText) -> "", executor);
	}

	public WikimediaStreamService(
			WindowStateStorePort windowStateStorePort,
			NotificationPort notificationPort,
			ArticleSummaryPort articleSummaryPort) {
		this(windowStateStorePort, notificationPort, articleSummaryPort, ForkJoinPool.commonPool());
	}

	public WikimediaStreamService(
			WindowStateStorePort windowStateStorePort,
			NotificationPort notificationPort,
			ArticleSummaryPort articleSummaryPort,
			Executor executor) {
		this.windowStateStorePort = windowStateStorePort;
		this.notificationPort = notificationPort;
		this.articleSummaryPort = articleSummaryPort;
		this.executor = executor;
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
		String globalKey = globalWindowKey(event);
		windowStateStorePort.record(globalKey, now, event.wiki());

		long count = windowStateStorePort.countBetween(key, from, now);
		if (count < BURST_THRESHOLD) {
			cooldownUntil.computeIfPresent(key, (ignored, until) -> until <= now ? null : until);
			return;
		}
		long uniqueUsers = windowStateStorePort.countBetween(userKey, from, now);
		if (uniqueUsers < UNIQUE_EDITOR_THRESHOLD) {
			return;
		}
		long botCount = windowStateStorePort.countBetween(botWindowKey(event), from, now);
		long userCount = Math.max(0L, count - botCount);
		if (userCount == 0) {
			return;
		}
		if (!tryAcquireCooldown(key, now)) {
			return;
		}

		long activeWikis = windowStateStorePort.countBetween(globalKey, from, now);
		String stats = "최근 5분 %d회 · 사람 %d · 고유 편집자 %d · 언어 %d"
				.formatted(count, userCount, uniqueUsers, activeWikis);
		String message = "%s 문서=%s, 위키=%s, 최근 5분 편집=%d회 (사람 %d회, 봇 %d회, 고유 편집자 %d명, 참여 언어 %d개), 마지막 편집자=%s, 링크=%s"
				.formatted(prefixOf(activeWikis), event.title(), event.wiki(), count, userCount, botCount, uniqueUsers, activeWikis, event.user(), event.url());
		long triggeredAt = System.currentTimeMillis();
		notificationPort.send(message, stats);
		CompletableFuture.runAsync(() -> {
			long queueWaitMs = System.currentTimeMillis() - triggeredAt;
			log.log(Level.INFO, "[BURST-QUEUE] wait=" + queueWaitMs + "ms");
			ArticleSummaryResult measured = measureSummary(event, count, stats);
			String summary = measured.text();
			if (summary == null || summary.isBlank() || summary.equals(stats)) {
				return;
			}
			notificationPort.updateSummary(event.wiki(), event.title(), summary, measured.totalElapsedMs());
		}, executor);
	}

	private ArticleSummaryResult measureSummary(WikimediaChangeEvent event, long count, String stats) {
		try {
			ArticleSummaryResult measured = articleSummaryPort.summarizeMeasured(event.wiki(), event.title(), count, List.of(), "");
			if (measured == null || measured.text() == null || measured.text().isBlank()) {
				long elapsed = measured == null ? 0L : measured.totalElapsedMs();
				return new ArticleSummaryResult(stats, elapsed);
			}
			return new ArticleSummaryResult(measured.text().strip(), measured.totalElapsedMs());
		}
		catch (RuntimeException ex) {
			return new ArticleSummaryResult(stats, 0L);
		}
	}

	private static String prefixOf(long activeWikis) {
		if (activeWikis >= 2) {
			return "[🚨 위키 글로벌 속보]";
		}
		return "[ℹ️ 위키 속보]";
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

	private static String globalWindowKey(WikimediaChangeEvent event) {
		return "wiki:burst:global:" + event.title();
	}

	private static String memberOf(WikimediaChangeEvent event, long now) {
		if (event.eventId() != null) {
			return event.eventId();
		}
		return event.user() + "@" + now;
	}

}
