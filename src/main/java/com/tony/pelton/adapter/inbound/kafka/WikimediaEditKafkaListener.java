package com.tony.pelton.adapter.inbound.kafka;

import com.tony.pelton.adapter.shared.KafkaTopics;
import com.tony.pelton.adapter.shared.PeltonMeters;
import com.tony.pelton.core.model.ArticleEdit;
import com.tony.pelton.core.port.in.DetectEditBurstUseCase;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import io.micrometer.core.instrument.MeterRegistry;

@Component
public class WikimediaEditKafkaListener {

	private final DetectEditBurstUseCase detectEditBurstUseCase;

	private final ObjectMapper objectMapper;

	private final MeterRegistry meterRegistry;

	public WikimediaEditKafkaListener(
			DetectEditBurstUseCase detectEditBurstUseCase,
			ObjectMapper objectMapper,
			MeterRegistry meterRegistry) {
		this.detectEditBurstUseCase = detectEditBurstUseCase;
		this.objectMapper = objectMapper;
		this.meterRegistry = meterRegistry;
	}

	@KafkaListener(topics = KafkaTopics.WIKI_RECENTCHANGE_TOPIC, groupId = "pelton-group")
	public void consume(String payload) {
		ArticleEdit event = objectMapper.readValue(payload, ArticleEdit.class);
		if (!isArticleChange(event)) {
			PeltonMeters.consume(meterRegistry, PeltonMeters.SKIPPED);
			return;
		}
		detectEditBurstUseCase.detect(event);
		PeltonMeters.consume(meterRegistry, PeltonMeters.ARTICLE);
	}

	private static boolean isArticleChange(ArticleEdit event) {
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
