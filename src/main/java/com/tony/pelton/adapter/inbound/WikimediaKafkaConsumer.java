package com.tony.pelton.adapter.inbound;

import com.tony.pelton.adapter.outbound.sse.SoundscapeSseBroadcaster;
import com.tony.pelton.adapter.support.KafkaTopics;
import com.tony.pelton.adapter.support.PeltonMeters;
import com.tony.pelton.core.model.WikimediaChangeEvent;
import com.tony.pelton.core.port.in.WikimediaStreamUseCase;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import io.micrometer.core.instrument.MeterRegistry;

@Component
public class WikimediaKafkaConsumer {

	private final WikimediaStreamUseCase wikimediaStreamUseCase;

	private final SoundscapeSseBroadcaster soundscapeSseBroadcaster;

	private final ObjectMapper objectMapper;

	private final MeterRegistry meterRegistry;

	public WikimediaKafkaConsumer(
			@Qualifier("wikimediaStreamUseCase") WikimediaStreamUseCase wikimediaStreamUseCase,
			SoundscapeSseBroadcaster soundscapeSseBroadcaster,
			ObjectMapper objectMapper,
			MeterRegistry meterRegistry) {
		this.wikimediaStreamUseCase = wikimediaStreamUseCase;
		this.soundscapeSseBroadcaster = soundscapeSseBroadcaster;
		this.objectMapper = objectMapper;
		this.meterRegistry = meterRegistry;
		PeltonMeters.register(meterRegistry);
	}

	@KafkaListener(topics = KafkaTopics.WIKI_RECENTCHANGE_TOPIC, groupId = "pelton-group")
	public void consume(String payload) {
		WikimediaChangeEvent event = objectMapper.readValue(payload, WikimediaChangeEvent.class);
		if (!isArticleChange(event)) {
			PeltonMeters.consume(meterRegistry, PeltonMeters.SKIPPED);
			return;
		}
		soundscapeSseBroadcaster.broadcastEdit(event.wiki(), event.title(), event.user(), event.bot());
		wikimediaStreamUseCase.process(event);
		PeltonMeters.consume(meterRegistry, PeltonMeters.ARTICLE);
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
