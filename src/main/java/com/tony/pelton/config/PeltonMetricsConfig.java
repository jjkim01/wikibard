package com.tony.pelton.config;

import com.tony.pelton.adapter.shared.PeltonMeters;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Configuration
public class PeltonMetricsConfig {

	@Bean
	public MeterBinder peltonMeterBinder(
			@Value("${pelton.kafka.topic.recent-change}") String recentChangeTopic,
			@Value("${pelton.kafka.topic.burst-summary}") String burstSummaryTopic) {
		return registry -> PeltonMeters.register(registry, List.of(recentChangeTopic, burstSummaryTopic));
	}

}
