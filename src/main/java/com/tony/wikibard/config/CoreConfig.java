package com.tony.wikibard.config;

import com.tony.wikibard.core.port.in.BurstHistoryQueryUseCase;
import com.tony.wikibard.core.port.in.BurstSummaryUseCase;
import com.tony.wikibard.core.port.in.DetectEditBurstUseCase;
import com.tony.wikibard.core.port.in.RelayBurstTasksUseCase;
import com.tony.wikibard.core.port.out.ArticleSummaryPort;
import com.tony.wikibard.core.port.out.BurstHistoryPort;
import com.tony.wikibard.core.port.out.BurstNotificationPort;
import com.tony.wikibard.core.port.out.BurstTaskOutboxPort;
import com.tony.wikibard.core.port.out.BurstTaskPublishPort;
import com.tony.wikibard.core.port.out.CooldownPort;
import com.tony.wikibard.core.port.out.RateLimitPort;
import com.tony.wikibard.core.port.out.EditBroadcastPort;
import com.tony.wikibard.core.port.out.WindowStateStorePort;
import com.tony.wikibard.core.service.BurstHistoryQueryService;
import com.tony.wikibard.core.service.BurstSummaryService;
import com.tony.wikibard.core.service.BurstTaskRelayService;
import com.tony.wikibard.core.service.EditBurstDetectionService;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration
public class CoreConfig {

	@Bean
	public BurstSummaryUseCase burstSummaryUseCase(
			ArticleSummaryPort articleSummaryPort,
			BurstNotificationPort notificationPort,
			BurstTaskOutboxPort burstTaskOutboxPort,
			BurstHistoryPort burstHistoryPort,
			RateLimitPort rateLimitPort,
			Clock clock) {
		return new BurstSummaryService(
				articleSummaryPort, notificationPort, burstTaskOutboxPort, burstHistoryPort, rateLimitPort, clock);
	}

	@Bean
	public RelayBurstTasksUseCase relayBurstTasksUseCase(
			BurstTaskOutboxPort burstTaskOutboxPort, BurstTaskPublishPort burstTaskPublishPort) {
		return new BurstTaskRelayService(burstTaskOutboxPort, burstTaskPublishPort);
	}

	@Bean
	public BurstHistoryQueryUseCase burstHistoryQueryUseCase(BurstHistoryPort burstHistoryPort) {
		return new BurstHistoryQueryService(burstHistoryPort);
	}

	@Bean
	public DetectEditBurstUseCase detectEditBurstUseCase(
			WindowStateStorePort windowStateStorePort,
			CooldownPort cooldownPort,
			BurstNotificationPort notificationPort,
			BurstTaskOutboxPort burstTaskOutboxPort,
			EditBroadcastPort editBroadcastPort,
			Clock clock) {
		return new EditBurstDetectionService(
				windowStateStorePort, cooldownPort, notificationPort, burstTaskOutboxPort, editBroadcastPort, clock);
	}

}
