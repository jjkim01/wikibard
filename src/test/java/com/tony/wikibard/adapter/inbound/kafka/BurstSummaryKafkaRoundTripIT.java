package com.tony.wikibard.adapter.inbound.kafka;

import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.BurstLevel;
import com.tony.wikibard.core.model.BurstTask;
import com.tony.wikibard.core.model.SummaryStatus;
import com.tony.wikibard.core.port.out.ArticleSummaryPort;
import com.tony.wikibard.core.port.out.ArticleSummaryResult;
import com.tony.wikibard.core.port.out.BurstHistoryPort;
import com.tony.wikibard.core.port.out.BurstNotificationPort;
import com.tony.wikibard.core.port.out.BurstTaskOutboxPort;
import com.tony.wikibard.support.BurstHistoryAwait;
import com.tony.wikibard.support.PostgresContainerConfiguration;
import com.tony.wikibard.support.TestcontainersConfiguration;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.time.Clock;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SpringBootTest
@ActiveProfiles("test")
@Import({TestcontainersConfiguration.class, PostgresContainerConfiguration.class})
@Tag("integration")
class BurstSummaryKafkaRoundTripIT {

	@MockitoBean
	private ArticleSummaryPort articleSummaryPort;

	@MockitoBean
	private BurstNotificationPort notificationPort;

	@Autowired
	private BurstTaskOutboxPort burstTaskOutboxPort;

	@Autowired
	private BurstHistoryPort burstHistoryPort;

	@Autowired
	private Clock clock;

	@Test
	void deliversAnOutboxTaskToTheSummaryConsumerThroughTheRelay() {
		when(articleSummaryPort.summarize(anyString(), anyString(), anyLong()))
				.thenReturn(new ArticleSummaryResult("원인\n전말", 1200L));

		UUID burstId = UUID.randomUUID();
		burstTaskOutboxPort.saveDetected(
				BurstHistory.detected(burstId, "enwiki", "Wikibard", BurstLevel.LOCAL, 3L, 3L, 2L, 1L, clock.instant()),
				new BurstTask(
						"enwiki",
						"Wikibard",
						3L,
						"최근 5분 3회 · 사람 3 · 고유 편집자 2 · 언어 1",
						clock.millis(),
						burstId));

		verify(notificationPort, timeout(30_000)).updateStatus("enwiki", "Wikibard", "PROCESSING");
		verify(notificationPort, timeout(30_000)).updateSummary(eq("enwiki"), eq("Wikibard"), eq("원인\n전말"), anyLong());
		BurstHistory completed = BurstHistoryAwait.awaitStatus(burstHistoryPort, burstId, SummaryStatus.COMPLETED);
		assertEquals("원인\n전말", completed.summary());
		assertEquals(1200L, completed.summaryElapsedMs());
	}

}
