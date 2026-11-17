package com.tony.pelton.flow;

import com.tony.pelton.core.model.BurstHistory;
import com.tony.pelton.core.model.BurstLevel;
import com.tony.pelton.core.model.SummaryOutcome;
import com.tony.pelton.core.model.SummaryStatus;
import com.tony.pelton.core.model.WikimediaChangeEvent;
import com.tony.pelton.core.port.in.WikimediaStreamUseCase;
import com.tony.pelton.core.port.out.ArticleSummaryPort;
import com.tony.pelton.core.port.out.ArticleSummaryResult;
import com.tony.pelton.core.port.out.BurstHistoryPort;
import com.tony.pelton.support.BurstHistoryAwait;
import com.tony.pelton.support.PostgresContainerConfiguration;
import com.tony.pelton.support.TestcontainersConfiguration;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

/**
 * 속보 판정(Redis 윈도우)부터 요약 큐(Kafka)를 지나 이력 저장(PostgreSQL)까지 한 흐름으로 확인한다.
 */
@SpringBootTest
@ActiveProfiles("test")
@Import({TestcontainersConfiguration.class, PostgresContainerConfiguration.class})
@Tag("integration")
class BurstHistoryFlowIT {

	@MockitoBean
	private ArticleSummaryPort articleSummaryPort;

	@Autowired
	@Qualifier("wikimediaStreamUseCase")
	private WikimediaStreamUseCase wikimediaStreamUseCase;

	@Autowired
	private BurstHistoryPort burstHistoryPort;

	@Test
	void storesADetectedBurstAndCompletesItWhenTheSummaryArrives() {
		String title = "Flow-" + UUID.randomUUID();
		when(articleSummaryPort.summarize(eq("enwiki"), eq(title), anyLong()))
				.thenReturn(new ArticleSummaryResult("원인\n전말", 900L));

		for (int i = 0; i < 3; i++) {
			wikimediaStreamUseCase.process(edit(title, i % 2 == 0 ? "editor-a" : "editor-b", "flow-" + title + i));
		}

		BurstHistory completed = BurstHistoryAwait.awaitTitle(burstHistoryPort, title, SummaryStatus.COMPLETED);
		assertEquals(SummaryStatus.COMPLETED, completed.summaryStatus());
		assertEquals(SummaryOutcome.AI, completed.summaryOutcome());
		assertEquals("원인\n전말", completed.summary());
		assertEquals(900L, completed.summaryElapsedMs());
		assertEquals(1, completed.summaryAttempts());
		assertEquals(BurstLevel.LOCAL, completed.level());
		assertEquals(3L, completed.editCount());
		assertEquals(2L, completed.uniqueEditorCount());
		assertNotNull(completed.summarizedAt());
	}

	private static WikimediaChangeEvent edit(String title, String user, String eventId) {
		return new WikimediaChangeEvent(
				eventId, "enwiki", title, user, false, Instant.now(), "요약", 0, "edit",
				"https://en.wikipedia.org/wiki/" + title);
	}

}
