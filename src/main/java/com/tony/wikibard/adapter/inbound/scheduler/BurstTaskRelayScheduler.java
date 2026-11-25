package com.tony.wikibard.adapter.inbound.scheduler;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import com.tony.wikibard.core.model.OutboxRelayReport;
import com.tony.wikibard.core.port.in.RelayBurstTasksUseCase;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 일정한 간격으로 아웃박스 릴레이를 호출한다. 회차가 끝난 뒤 간격을 재므로 한 회차가 길어져도 겹치지 않는다.
 * 아웃박스를 읽거나 지우지 못해도 스케줄이 멈추지 않도록 예외는 로그와 지표로만 남긴다.
 */
@Component
public class BurstTaskRelayScheduler {

	private static final Logger log = LoggerFactory.getLogger(BurstTaskRelayScheduler.class);

	private final RelayBurstTasksUseCase relayBurstTasksUseCase;

	private final MeterRegistry meterRegistry;

	public BurstTaskRelayScheduler(RelayBurstTasksUseCase relayBurstTasksUseCase, MeterRegistry meterRegistry) {
		this.relayBurstTasksUseCase = relayBurstTasksUseCase;
		this.meterRegistry = meterRegistry;
	}

	@Scheduled(fixedDelayString = "${wikibard.outbox.relay-delay-ms}", initialDelayString = "${wikibard.outbox.relay-delay-ms}")
	public void relay() {
		try {
			OutboxRelayReport report = relayBurstTasksUseCase.relayPending();
			WikibardMeters.outboxRelayed(meterRegistry, report.published());
			if (report.failed()) {
				WikibardMeters.outboxRelayFailure(meterRegistry);
				log.warn("[OUTBOX] 요약 작업을 큐로 발행하지 못해 다음 회차로 미룹니다. published={}", report.published());
			}
		}
		catch (RuntimeException ex) {
			WikibardMeters.outboxRelayFailure(meterRegistry);
			log.warn("[OUTBOX] 아웃박스를 읽거나 지우지 못했습니다.", ex);
		}
	}

}
