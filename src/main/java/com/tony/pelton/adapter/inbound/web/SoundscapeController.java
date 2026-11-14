package com.tony.pelton.adapter.inbound.web;

import com.tony.pelton.adapter.outbound.sse.SoundscapeSseBroadcaster;
import com.tony.pelton.core.model.BurstTask;
import com.tony.pelton.core.port.out.BurstTaskPublishPort;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Clock;

@RestController
public class SoundscapeController {

	private final SoundscapeSseBroadcaster soundscapeSseBroadcaster;

	private final BurstTaskPublishPort burstTaskPublishPort;

	private final Clock clock;

	public SoundscapeController(
			SoundscapeSseBroadcaster soundscapeSseBroadcaster,
			BurstTaskPublishPort burstTaskPublishPort,
			Clock clock) {
		this.soundscapeSseBroadcaster = soundscapeSseBroadcaster;
		this.burstTaskPublishPort = burstTaskPublishPort;
		this.clock = clock;
	}

	@GetMapping(path = "/api/stream/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
	public SseEmitter stream() {
		return soundscapeSseBroadcaster.subscribe();
	}

	@PostMapping("/api/stream/burst/retry")
	public ResponseEntity<Void> retry(@RequestBody BurstRetryRequest request) {
		burstTaskPublishPort.publish(new BurstTask(
				request.wiki(),
				request.title(),
				request.editCount(),
				request.stats(),
				clock.millis()));
		return ResponseEntity.ok().build();
	}

	public record BurstRetryRequest(String wiki, String title, long editCount, String stats) {
	}

}
