package com.tony.pelton.config;

import com.tony.pelton.adapter.support.PeltonMeters;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class PeltonMetricsConfig {

	@Bean
	public MeterBinder peltonMeterBinder() {
		return PeltonMeters::register;
	}

}
