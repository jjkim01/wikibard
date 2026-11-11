package com.tony.pelton.adapter.inbound.web;

import com.tony.pelton.adapter.outbound.sse.SoundscapeSseBroadcaster;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
public class SoundscapeController {

	private final SoundscapeSseBroadcaster soundscapeSseBroadcaster;

	public SoundscapeController(SoundscapeSseBroadcaster soundscapeSseBroadcaster) {
		this.soundscapeSseBroadcaster = soundscapeSseBroadcaster;
	}

	@GetMapping(path = "/api/stream/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
	public SseEmitter stream() {
		return soundscapeSseBroadcaster.subscribe();
	}

}
