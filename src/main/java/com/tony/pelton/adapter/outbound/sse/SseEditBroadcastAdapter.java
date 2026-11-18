package com.tony.pelton.adapter.outbound.sse;

import com.tony.pelton.adapter.shared.SoundscapeSseBroadcaster;
import com.tony.pelton.core.model.ArticleEdit;
import com.tony.pelton.core.port.out.EditBroadcastPort;
import org.springframework.stereotype.Component;

@Component
public class SseEditBroadcastAdapter implements EditBroadcastPort {

	private final SoundscapeSseBroadcaster soundscapeSseBroadcaster;

	public SseEditBroadcastAdapter(SoundscapeSseBroadcaster soundscapeSseBroadcaster) {
		this.soundscapeSseBroadcaster = soundscapeSseBroadcaster;
	}

	@Override
	public void broadcast(ArticleEdit event) {
		soundscapeSseBroadcaster.broadcastEdit(event.wiki(), event.title(), event.user(), event.bot());
	}

}
