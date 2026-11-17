package com.tony.pelton.config;

import com.tony.pelton.adapter.support.PeltonMeters;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.context.annotation.Configuration;

@Configuration
public class PeltonMetricsConfig {

	public PeltonMetricsConfig(MeterRegistry registry) {
		PeltonMeters.register(registry);
	}

}
