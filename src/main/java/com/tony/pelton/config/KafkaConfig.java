package com.tony.pelton.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaConfig {

	private static final String DEAD_LETTER_SUFFIX = ".DLT";

	@Bean
	public NewTopic wikiRecentChangeTopic(@Value("${pelton.kafka.topic.recent-change}") String topic) {
		return TopicBuilder.name(topic)
				.partitions(3)
				.replicas(1)
				.build();
	}

	@Bean
	public NewTopic burstSummaryTopic(@Value("${pelton.kafka.topic.burst-summary}") String topic) {
		return TopicBuilder.name(topic)
				.partitions(1)
				.replicas(1)
				.build();
	}

	@Bean
	public NewTopic wikiRecentChangeDltTopic(@Value("${pelton.kafka.topic.recent-change}") String topic) {
		return TopicBuilder.name(topic + DEAD_LETTER_SUFFIX)
				.partitions(3)
				.replicas(1)
				.build();
	}

	@Bean
	public NewTopic burstSummaryDltTopic(@Value("${pelton.kafka.topic.burst-summary}") String topic) {
		return TopicBuilder.name(topic + DEAD_LETTER_SUFFIX)
				.partitions(1)
				.replicas(1)
				.build();
	}

}
