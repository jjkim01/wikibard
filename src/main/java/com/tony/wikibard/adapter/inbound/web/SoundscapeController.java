package com.tony.wikibard.adapter.inbound.web;

import com.tony.wikibard.adapter.shared.SoundscapeSseBroadcaster;
import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.port.in.BurstSummaryUseCase;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Clock;
import java.util.UUID;

@RestController
public class SoundscapeController {

	private final SoundscapeSseBroadcaster soundscapeSseBroadcaster;

	private final BurstSummaryUseCase burstSummaryUseCase;

	private final Clock clock;

	public SoundscapeController(
			SoundscapeSseBroadcaster soundscapeSseBroadcaster,
			BurstSummaryUseCase burstSummaryUseCase,
			Clock clock) {
		this.soundscapeSseBroadcaster = soundscapeSseBroadcaster;
		this.burstSummaryUseCase = burstSummaryUseCase;
		this.clock = clock;
	}

	@GetMapping(path = "/api/stream/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
	public SseEmitter stream() {
		return soundscapeSseBroadcaster.subscribe();
	}

	@PostMapping("/api/stream/burst/retry")
	public ResponseEntity<Void> retry(@RequestBody BurstRetryRequest request) {
		burstSummaryUseCase.enqueue(new BurstTask(
				request.wiki(),
				request.title(),
				request.editCount(),
				request.stats(),
				clock.millis(),
				request.burstId()));
		return ResponseEntity.ok().build();
	}

	public record BurstRetryRequest(String wiki, String title, long editCount, String stats, UUID burstId) {
	}

}
