package com.tony.wikibard.adapter.inbound.kafka;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import com.tony.wikibard.core.model.ArticleEdit;
import com.tony.wikibard.core.port.in.DetectEditBurstUseCase;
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

	@KafkaListener(topics = "${wikibard.kafka.topic.recent-change}", groupId = "wikibard-group")
	public void consume(String payload) {
		ArticleEdit event = objectMapper.readValue(payload, ArticleEdit.class);
		if (!isArticleChange(event)) {
			WikibardMeters.consume(meterRegistry, WikibardMeters.SKIPPED);
			return;
		}
		detectEditBurstUseCase.detect(event);
		WikibardMeters.consume(meterRegistry, WikibardMeters.ARTICLE);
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
