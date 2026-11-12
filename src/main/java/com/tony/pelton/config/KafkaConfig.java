package com.tony.pelton.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaConfig {

	public static final String WIKI_RECENTCHANGE_TOPIC = "wiki-recentchange";

	public static final String BURST_SUMMARY_TOPIC = "wiki-burst-summary";

	@Bean
	public NewTopic wikiRecentChangeTopic() {
		return TopicBuilder.name(WIKI_RECENTCHANGE_TOPIC)
				.partitions(3)
				.replicas(1)
				.build();
	}

	@Bean
	public NewTopic burstSummaryTopic() {
		return TopicBuilder.name(BURST_SUMMARY_TOPIC)
				.partitions(1)
				.replicas(1)
				.build();
	}

}
