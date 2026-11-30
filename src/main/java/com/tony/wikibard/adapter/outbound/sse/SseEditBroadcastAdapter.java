package com.tony.wikibard.adapter.outbound.sse;

import com.tony.wikibard.adapter.shared.SoundscapeSseBroadcaster;
import com.tony.wikibard.core.model.ArticleEdit;
import com.tony.wikibard.core.port.out.EditBroadcastPort;
import org.springframework.stereotype.Component;

@Component
public class SseEditBroadcastAdapter implements EditBroadcastPort {

	private final SoundscapeSseBroadcaster soundscapeSseBroadcaster;

	public SseEditBroadcastAdapter(SoundscapeSseBroadcaster soundscapeSseBroadcaster) {
		this.soundscapeSseBroadcaster = soundscapeSseBroadcaster;
	}

	@Override
	public void broadcast(ArticleEdit event) {
		soundscapeSseBroadcaster.broadcastEdit(event.wiki(), event.title(), event.user(), event.bot(), event.changeSize());
	}

}
