package com.tony.pelton.adapter.outbound;

import com.tony.pelton.adapter.sse.SoundscapeSseBroadcaster;
import com.tony.pelton.core.model.WikimediaChangeEvent;
import com.tony.pelton.core.port.out.EditBroadcastPort;
import org.springframework.stereotype.Component;

@Component
public class SseEditBroadcastAdapter implements EditBroadcastPort {

	private final SoundscapeSseBroadcaster soundscapeSseBroadcaster;

	public SseEditBroadcastAdapter(SoundscapeSseBroadcaster soundscapeSseBroadcaster) {
		this.soundscapeSseBroadcaster = soundscapeSseBroadcaster;
	}

	@Override
	public void broadcast(WikimediaChangeEvent event) {
		soundscapeSseBroadcaster.broadcastEdit(event.wiki(), event.title(), event.user(), event.bot());
	}

}
