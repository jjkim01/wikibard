package com.tony.pelton.adapter.outbound.sse;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 브라우저 사운드스케이프 클라이언트에 편집과 속보를 흘려 보낸다.
 */
@Component
public class SoundscapeSseBroadcaster {

	private static final Logger log = LoggerFactory.getLogger(SoundscapeSseBroadcaster.class);

	private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();

	private final ObjectMapper objectMapper;

	public SoundscapeSseBroadcaster(ObjectMapper objectMapper) {
		this.objectMapper = objectMapper;
	}

	@PreDestroy
	public void closeAll() {
		for (SseEmitter emitter : emitters) {
			try {
				emitter.complete();
			}
			catch (RuntimeException ignored) {
				// 이미 닫힌 연결은 목록에서만 빼면 된다.
			}
		}
		emitters.clear();
	}

	public SseEmitter subscribe() {
		SseEmitter emitter = new SseEmitter(Long.MAX_VALUE);
		emitters.add(emitter);
		emitter.onCompletion(() -> emitters.remove(emitter));
		emitter.onTimeout(() -> remove(emitter));
		emitter.onError(error -> remove(emitter));
		return emitter;
	}

	public void broadcastEdit(String wiki, String title, String user, boolean bot) {
		send("edit", new EditPayload(wiki, title, user, bot));
	}

	public void broadcastBurst(String level, String title, String wiki, String message) {
		broadcastBurst(level, title, wiki, message, null);
	}

	public void broadcastBurst(String level, String title, String wiki, String message, String summary) {
		send("burst", new BurstPayload(level, title, wiki, message, summary));
	}

	public void broadcastSummary(String wiki, String title, String summary) {
		broadcastSummary(wiki, title, summary, 0L);
	}

	public void broadcastSummary(String wiki, String title, String summary, long elapsedMs) {
		send("summary", new SummaryPayload(wiki, title, summary, elapsedMs));
	}

	public void broadcastStatus(String wiki, String title, String status) {
		send("summary_status", new SummaryStatusPayload(wiki, title, status));
	}

	private void send(String eventName, Object payload) {
		String json;
		try {
			json = objectMapper.writeValueAsString(payload);
		}
		catch (RuntimeException ex) {
			log.warn("사운드스케이프 이벤트를 직렬화하지 못했습니다.", ex);
			return;
		}
		for (SseEmitter emitter : emitters) {
			try {
				emitter.send(SseEmitter.event().name(eventName).data(json));
			}
			catch (IOException | RuntimeException ex) {
				remove(emitter);
			}
		}
	}

	private void remove(SseEmitter emitter) {
		if (!emitters.remove(emitter)) {
			return;
		}
		try {
			emitter.complete();
		}
		catch (RuntimeException ignored) {
			// 이미 닫힌 연결은 목록에서만 빼면 된다.
		}
	}

	private record EditPayload(String wiki, String title, String user, boolean bot) {
	}

	private record BurstPayload(String level, String title, String wiki, String message, String summary) {
	}

	private record SummaryPayload(String wiki, String title, String summary, long elapsedMs) {
	}

	private record SummaryStatusPayload(String wiki, String title, String status) {
	}

}
