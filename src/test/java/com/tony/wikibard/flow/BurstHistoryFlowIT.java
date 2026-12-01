package com.tony.wikibard.flow;

import com.tony.wikibard.core.model.ArticleEdit;
import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.SummaryOutcome;
import com.tony.wikibard.core.model.SummaryStatus;
import com.tony.wikibard.core.port.in.DetectEditBurstUseCase;
import com.tony.wikibard.core.port.out.ArticleSummaryPort;
import com.tony.wikibard.core.port.out.ArticleSummaryResult;
import com.tony.wikibard.core.port.out.BurstHistoryPort;
import com.tony.wikibard.support.BurstHistoryAwait;
import org.awaitility.Awaitility;
import com.tony.wikibard.support.PostgresContainerConfiguration;
import com.tony.wikibard.support.TestcontainersConfiguration;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.time.Duration;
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
	private DetectEditBurstUseCase detectEditBurstUseCase;

	@Autowired
	private BurstHistoryPort burstHistoryPort;

	@Autowired
	private JdbcTemplate jdbc;

	@Test
	void storesADetectedBurstAndCompletesItWhenTheSummaryArrives() {
		String title = "Flow-" + UUID.randomUUID();
		when(articleSummaryPort.summarize(eq("enwiki"), eq(title), anyLong()))
				.thenReturn(new ArticleSummaryResult("원인\n전말", 900L));

		for (int i = 0; i < 3; i++) {
			detectEditBurstUseCase.detect(edit(title, i % 2 == 0 ? "editor-a" : "editor-b", "flow-" + title + i));
		}

		UUID burstId = Awaitility.await().atMost(Duration.ofSeconds(30)).until(
				() -> jdbc.queryForList("SELECT id FROM burst_history WHERE title = ?", UUID.class, title),
				ids -> !ids.isEmpty()).get(0);
		BurstHistory completed = BurstHistoryAwait.awaitStatus(burstHistoryPort, burstId, SummaryStatus.COMPLETED);
		assertEquals(SummaryStatus.COMPLETED, completed.summaryStatus());
		assertEquals(SummaryOutcome.AI, completed.summaryOutcome());
		assertEquals("원인\n전말", completed.summary());
		assertEquals(900L, completed.summaryElapsedMs());
		assertEquals(1, completed.summaryAttempts());
		assertEquals(3L, completed.editCount());
		assertEquals(2L, completed.uniqueEditorCount());
		assertNotNull(completed.summarizedAt());
	}

	private static ArticleEdit edit(String title, String user, String eventId) {
		return new ArticleEdit(
				eventId, "enwiki", title, user, false, 0, "edit",
				null);
	}

}
