package com.tony.pelton.adapter.inbound;

import com.tony.pelton.adapter.outbound.sse.SoundscapeSseBroadcaster;
import com.tony.pelton.config.KafkaConfig;
import com.tony.pelton.core.model.WikimediaChangeEvent;
import com.tony.pelton.core.port.in.WikimediaStreamUseCase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class WikimediaKafkaConsumer {

	private static final Logger log = LoggerFactory.getLogger(WikimediaKafkaConsumer.class);

	private final WikimediaStreamUseCase wikimediaStreamUseCase;

	private final SoundscapeSseBroadcaster soundscapeSseBroadcaster;

	private final ObjectMapper objectMapper;

	public WikimediaKafkaConsumer(
			@Qualifier("wikimediaStreamUseCase") WikimediaStreamUseCase wikimediaStreamUseCase,
			SoundscapeSseBroadcaster soundscapeSseBroadcaster,
			ObjectMapper objectMapper) {
		this.wikimediaStreamUseCase = wikimediaStreamUseCase;
		this.soundscapeSseBroadcaster = soundscapeSseBroadcaster;
		this.objectMapper = objectMapper;
	}

	@KafkaListener(topics = KafkaConfig.WIKI_RECENTCHANGE_TOPIC, groupId = "pelton-group")
	public void consume(String payload) {
		try {
			WikimediaChangeEvent event = objectMapper.readValue(payload, WikimediaChangeEvent.class);
			if (!isArticleChange(event)) {
				return;
			}
			soundscapeSseBroadcaster.broadcastEdit(event.wiki(), event.title(), event.user(), event.bot());
			wikimediaStreamUseCase.process(event);
		}
		catch (RuntimeException ex) {
			log.warn("wiki-recentchange 메시지를 건너뜁니다.", ex);
		}
	}

	private static boolean isArticleChange(WikimediaChangeEvent event) {
		if (event.namespace() == null || event.namespace() != 0) {
			return false;
		}
		if (!"edit".equals(event.type()) && !"new".equals(event.type())) {
			return false;
		}
		return event.wiki() != null
				&& event.wiki().endsWith("wiki")
				&& !event.wiki().equals("wikidatawiki")
				&& !event.wiki().equals("commonswiki");
	}

}
