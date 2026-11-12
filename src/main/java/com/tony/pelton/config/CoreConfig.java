package com.tony.pelton.config;

import com.tony.pelton.core.port.in.WikimediaStreamUseCase;
import com.tony.pelton.core.port.out.BurstTaskPublishPort;
import com.tony.pelton.core.port.out.NotificationPort;
import com.tony.pelton.core.port.out.WindowStateStorePort;
import com.tony.pelton.core.service.WikimediaStreamService;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class CoreConfig {

	@Bean(name = "wikimediaStreamUseCase")
	public WikimediaStreamUseCase wikimediaStreamUseCase(
			WindowStateStorePort windowStateStorePort,
			NotificationPort notificationPort,
			BurstTaskPublishPort burstTaskPublishPort) {
		return new WikimediaStreamService(windowStateStorePort, notificationPort, burstTaskPublishPort);
	}

}
