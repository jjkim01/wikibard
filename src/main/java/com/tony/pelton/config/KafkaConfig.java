package com.tony.pelton.config;

import com.tony.pelton.adapter.support.KafkaTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaConfig {

	@Bean
	public NewTopic wikiRecentChangeTopic() {
		return TopicBuilder.name(KafkaTopics.WIKI_RECENTCHANGE_TOPIC)
				.partitions(3)
				.replicas(1)
				.build();
	}

	@Bean
	public NewTopic burstSummaryTopic() {
		return TopicBuilder.name(KafkaTopics.BURST_SUMMARY_TOPIC)
				.partitions(1)
				.replicas(1)
				.build();
	}

	@Bean
	public NewTopic wikiRecentChangeDltTopic() {
		return TopicBuilder.name(KafkaTopics.WIKI_RECENTCHANGE_DLT)
				.partitions(3)
				.replicas(1)
				.build();
	}

	@Bean
	public NewTopic burstSummaryDltTopic() {
		return TopicBuilder.name(KafkaTopics.BURST_SUMMARY_DLT)
				.partitions(1)
				.replicas(1)
				.build();
	}

}
