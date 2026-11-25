package com.tony.wikibard.config;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Configuration
public class WikibardMetricsConfig {

	@Bean
	public MeterBinder wikibardMeterBinder(
			@Value("${wikibard.kafka.topic.recent-change}") String recentChangeTopic,
			@Value("${wikibard.kafka.topic.burst-summary}") String burstSummaryTopic) {
		return registry -> WikibardMeters.register(registry, List.of(recentChangeTopic, burstSummaryTopic));
	}

}
