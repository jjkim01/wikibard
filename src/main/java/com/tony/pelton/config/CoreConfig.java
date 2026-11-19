package com.tony.pelton.config;

import com.tony.pelton.core.port.in.BurstHistoryQueryUseCase;
import com.tony.pelton.core.port.in.BurstSummaryUseCase;
import com.tony.pelton.core.port.in.DetectEditBurstUseCase;
import com.tony.pelton.core.port.in.RelayBurstTasksUseCase;
import com.tony.pelton.core.port.out.ArticleSummaryPort;
import com.tony.pelton.core.port.out.BurstHistoryPort;
import com.tony.pelton.core.port.out.BurstNotificationPort;
import com.tony.pelton.core.port.out.BurstTaskOutboxPort;
import com.tony.pelton.core.port.out.BurstTaskPublishPort;
import com.tony.pelton.core.port.out.CooldownPort;
import com.tony.pelton.core.port.out.EditBroadcastPort;
import com.tony.pelton.core.port.out.WindowStateStorePort;
import com.tony.pelton.core.service.BurstHistoryQueryService;
import com.tony.pelton.core.service.BurstSummaryService;
import com.tony.pelton.core.service.BurstTaskRelayService;
import com.tony.pelton.core.service.EditBurstDetectionService;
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
			Clock clock) {
		return new BurstSummaryService(
				articleSummaryPort, notificationPort, burstTaskOutboxPort, burstHistoryPort, clock);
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
