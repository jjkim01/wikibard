package com.tony.wikibard.support;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;

import java.util.List;

/**
 * 지표를 남기는 어댑터를 슬라이스 테스트에 올릴 때 쓰는 메모리 지표 저장소.
 */
@TestConfiguration(proxyBeanMethods = false)
public class SimpleMeterRegistryConfiguration {

	@Bean
	MeterRegistry meterRegistry() {
		MeterRegistry registry = new SimpleMeterRegistry();
		WikibardMeters.register(registry, List.of());
		return registry;
	}

}
