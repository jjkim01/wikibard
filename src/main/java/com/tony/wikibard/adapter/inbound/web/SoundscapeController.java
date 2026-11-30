package com.tony.wikibard.adapter.inbound.web;

import com.tony.wikibard.adapter.shared.SoundscapeSseBroadcaster;
import com.tony.wikibard.core.port.in.BurstSummaryUseCase;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.UUID;

@RestController
public class SoundscapeController {

	private final SoundscapeSseBroadcaster soundscapeSseBroadcaster;

	private final BurstSummaryUseCase burstSummaryUseCase;

	public SoundscapeController(
			SoundscapeSseBroadcaster soundscapeSseBroadcaster,
			BurstSummaryUseCase burstSummaryUseCase) {
		this.soundscapeSseBroadcaster = soundscapeSseBroadcaster;
		this.burstSummaryUseCase = burstSummaryUseCase;
	}

	/**
	 * 실시간 편집 스트림. 동시 연결이 상한에 닿으면 503으로 거절한다.
	 */
	@GetMapping(path = "/api/stream/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
	public ResponseEntity<SseEmitter> stream() {
		return soundscapeSseBroadcaster.subscribe()
				.map(ResponseEntity::ok)
				.orElseGet(() -> ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build());
	}

	/**
	 * 요약이 실패한 카드의 재시도. 요청에서는 속보 식별자만 받고, 문서 정보는 저장된 이력에서 가져온다.
	 * 요청 본문에 다른 값(wiki, title 등)이 있어도 쓰지 않는다.
	 */
	@PostMapping("/api/stream/burst/retry")
	public ResponseEntity<Void> retry(@RequestBody BurstRetryRequest request, HttpServletRequest http) {
		if (request == null || request.burstId() == null) {
			return ResponseEntity.badRequest().build();
		}
		// 요청자는 연결한 쪽의 IP로 센다. X-Forwarded-For 같은 헤더는 클라이언트가 마음대로 바꿀 수 있어 쓰지 않는다
		return switch (burstSummaryUseCase.retry(request.burstId(), http.getRemoteAddr())) {
			case QUEUED -> ResponseEntity.accepted().build();
			case NOT_FOUND -> ResponseEntity.notFound().build();
			case NOT_RETRYABLE -> ResponseEntity.status(HttpStatus.CONFLICT).build();
			case RATE_LIMITED -> ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS).build();
		};
	}

	public record BurstRetryRequest(UUID burstId) {
	}

}
