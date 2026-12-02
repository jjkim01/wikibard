package com.tony.wikibard.adapter.outbound.jpa;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.BurstTask;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.List;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * DB가 죽어도 이력 쓰기가 자신을 부른 Kafka 큐 처리를 오래 붙잡지 않고 실패를 삼키는지 확인한다.
 * 다른 테스트와 컨테이너를 공유하지 않도록 이 클래스만의 컨테이너를 쓴다.
 */
@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import({BurstHistoryJpaAdapter.class, BurstTaskOutboxJpaAdapter.class, BurstHistoryOutageIT.Metrics.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
@Testcontainers
@Tag("integration")
class BurstHistoryOutageIT {

	private static final Duration OUTAGE_WRITE_BUDGET = Duration.ofSeconds(5);

	@Container
	@ServiceConnection
	static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(DockerImageName.parse("postgres:16-alpine"));

	@TestConfiguration(proxyBeanMethods = false)
	static class Metrics {

		@Bean
		MeterRegistry meterRegistry() {
			MeterRegistry registry = new SimpleMeterRegistry();
			WikibardMeters.register(registry, List.of());
			return registry;
		}

	}

	@Autowired
	private BurstHistoryJpaAdapter adapter;

	@Autowired
	private BurstTaskOutboxJpaAdapter outbox;

	@Autowired
	private BurstHistoryJpaRepository historyRepository;

	@Autowired
	private MeterRegistry registry;

	@Test
	void failsFastAndSwallowsTheWritesWhileTheDatabaseIsDown() {
		outbox.saveDetected(detected(), task());
		assertEquals(1, StoredHistories.recent(historyRepository, 10).size());

		POSTGRES.stop();

		long started = System.nanoTime();
		boolean detectedSaved = outbox.saveDetected(detected(), task());
		adapter.recordProcessing(UUID.randomUUID());
		boolean taskSaved = outbox.save(task());
		Duration elapsed = Duration.ofNanos(System.nanoTime() - started);

		assertTrue(elapsed.compareTo(OUTAGE_WRITE_BUDGET) < 0, "쓰기 세 번에 " + elapsed + " 걸렸습니다.");
		assertEquals(1d, failures(WikibardMeters.RECORD_DETECTED));
		assertEquals(1d, failures(WikibardMeters.RECORD_PROCESSING));
		assertFalse(detectedSaved);
		assertFalse(taskSaved);
		assertEquals(1d, failures(WikibardMeters.OUTBOX_SAVE));
	}

	private double failures(String operation) {
		return registry.get(WikibardMeters.HISTORY_WRITE_FAILURES).tag(WikibardMeters.TAG_OPERATION, operation).counter().count();
	}

	private static BurstTask task() {
		return new BurstTask("enwiki", "Wikibard", 3L, "stats", 1_700_000_000_000L, null);
	}

	private static BurstHistory detected() {
		return BurstHistory.detected(UUID.randomUUID(), "enwiki", "Wikibard", 3L, 3L, 2L, Instant.now());
	}

}
