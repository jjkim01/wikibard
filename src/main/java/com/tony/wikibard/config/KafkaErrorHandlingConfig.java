package com.tony.wikibard.config;

import com.tony.wikibard.adapter.inbound.kafka.BurstSummaryKafkaListener;
import com.tony.wikibard.adapter.inbound.kafka.InvalidKafkaPayloadException;
import com.tony.wikibard.adapter.shared.WikibardMeters;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.util.backoff.BackOff;
import tools.jackson.core.JacksonException;

import io.micrometer.core.instrument.MeterRegistry;

@Configuration
public class KafkaErrorHandlingConfig {

	private static final Logger log = LoggerFactory.getLogger(KafkaErrorHandlingConfig.class);

	static BackOff backOffFor(String topic, String burstSummaryTopic, String recentChangeTopic) {
		if (burstSummaryTopic.equals(topic)) {
			ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(1);
			backOff.setInitialInterval(2_000L);
			backOff.setMultiplier(1.0);
			backOff.setMaxInterval(2_000L);
			return backOff;
		}
		if (recentChangeTopic.equals(topic)) {
			ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(2);
			backOff.setInitialInterval(200L);
			backOff.setMultiplier(2.0);
			backOff.setMaxInterval(1_000L);
			return backOff;
		}
		return new ExponentialBackOffWithMaxRetries(0);
	}

	@Bean
	CommonErrorHandler kafkaErrorHandler(
			KafkaTemplate<String, String> kafkaTemplate,
			BurstSummaryKafkaListener burstSummaryKafkaListener,
			MeterRegistry meterRegistry,
			@Value("${wikibard.kafka.topic.burst-summary}") String burstSummaryTopic,
			@Value("${wikibard.kafka.topic.recent-change}") String recentChangeTopic) {
		DeadLetterPublishingRecoverer deadLetter = new DeadLetterPublishingRecoverer(
				kafkaTemplate,
				(record, ex) -> new TopicPartition(record.topic() + ".DLT", record.partition()));
		ConsumerRecordRecoverer recoverer = (record, ex) -> {
			deadLetter.accept(record, ex);
			WikibardMeters.dlt(meterRegistry, record.topic());
			if (burstSummaryTopic.equals(record.topic()) && record.value() instanceof String payload) {
				burstSummaryKafkaListener.giveUp(payload);
			}
		};
		DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOffFor("", burstSummaryTopic, recentChangeTopic));
		handler.setBackOffFunction((record, ex) -> backOffFor(record.topic(), burstSummaryTopic, recentChangeTopic));
		handler.addNotRetryableExceptions(JacksonException.class, InvalidKafkaPayloadException.class);
		handler.setRetryListeners((record, ex, attempt) -> {
			WikibardMeters.deliveryFailure(meterRegistry, record.topic());
			Throwable cause = ex == null ? null : (ex.getCause() == null ? ex : ex.getCause());
			log.warn("[KAFKA-RETRY] topic={} partition={} offset={} attempt={} cause={}",
					record.topic(), record.partition(), record.offset(), attempt,
					cause == null ? "" : cause.getClass().getName());
		});
		return handler;
	}

}
