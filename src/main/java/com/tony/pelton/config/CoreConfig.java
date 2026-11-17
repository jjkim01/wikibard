package com.tony.pelton.config;

import com.tony.pelton.core.port.in.BurstHistoryQueryUseCase;
import com.tony.pelton.core.port.in.BurstSummaryUseCase;
import com.tony.pelton.core.port.in.WikimediaStreamUseCase;
import com.tony.pelton.core.port.out.ArticleSummaryPort;
import com.tony.pelton.core.port.out.BurstHistoryPort;
import com.tony.pelton.core.port.out.BurstTaskPublishPort;
import com.tony.pelton.core.port.out.CooldownPort;
import com.tony.pelton.core.port.out.EditBroadcastPort;
import com.tony.pelton.core.port.out.NotificationPort;
import com.tony.pelton.core.port.out.WindowStateStorePort;
import com.tony.pelton.core.service.BurstHistoryQueryService;
import com.tony.pelton.core.service.BurstSummaryService;
import com.tony.pelton.core.service.WikimediaStreamService;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration
public class CoreConfig {

	@Bean
	public BurstSummaryUseCase burstSummaryUseCase(
			ArticleSummaryPort articleSummaryPort,
			NotificationPort notificationPort,
			BurstTaskPublishPort burstTaskPublishPort,
			BurstHistoryPort burstHistoryPort,
			Clock clock) {
		return new BurstSummaryService(
				articleSummaryPort, notificationPort, burstTaskPublishPort, burstHistoryPort, clock);
	}

	@Bean
	public BurstHistoryQueryUseCase burstHistoryQueryUseCase(BurstHistoryPort burstHistoryPort) {
		return new BurstHistoryQueryService(burstHistoryPort);
	}

	@Bean(name = "wikimediaStreamUseCase")
	public WikimediaStreamUseCase wikimediaStreamUseCase(
			WindowStateStorePort windowStateStorePort,
			CooldownPort cooldownPort,
			NotificationPort notificationPort,
			BurstHistoryPort burstHistoryPort,
			BurstSummaryUseCase burstSummaryUseCase,
			EditBroadcastPort editBroadcastPort,
			Clock clock) {
		return new WikimediaStreamService(
				windowStateStorePort, cooldownPort, notificationPort, burstHistoryPort, burstSummaryUseCase,
				editBroadcastPort, clock);
	}

}
