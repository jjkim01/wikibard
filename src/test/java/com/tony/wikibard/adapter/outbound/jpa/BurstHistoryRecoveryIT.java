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
import org.awaitility.Awaitility;
import org.testcontainers.containers.Container.ExecResult;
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
 * DB 장애가 끝나면 앱을 다시 시작하지 않아도 이력 저장이 되살아나는지 확인한다.
 *
 * <p>장애는 DB가 새 연결을 받지 않게 하고 이미 맺은 연결을 모두 끊는 것으로 흉내 낸다. 컨테이너를 멈췄다 다시
 * 켜면 포트가 바뀌어 앱이 같은 주소로 붙을 수 없으므로, 같은 컨테이너 안에서 연결만 막았다 푼다.
 *
 * <p>HikariCP는 0.5초 안에 쓴 연결을 살아 있는지 검사하지 않고 내준다. 장애와 복구를 몇 밀리초 안에 끝내면
 * 끊긴 연결이 검사 없이 나가 복구 직후 저장이 실패할 수 있으므로, 실제 장애처럼 장애 상태를 그보다 길게 두고,
 * 복구 뒤에는 한 번의 시도가 아니라 정해진 시간 안에 저장이 되살아나는지를 본다.
 * 다른 테스트와 컨테이너를 공유하지 않도록 이 클래스만의 컨테이너를 쓴다.
 */
@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import({BurstHistoryJpaAdapter.class, BurstTaskOutboxJpaAdapter.class, BurstHistoryRecoveryIT.Metrics.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
@Testcontainers
@Tag("integration")
class BurstHistoryRecoveryIT {

	/** HikariCP가 검사 없이 연결을 내주는 0.5초보다 길게 둔다. */
	private static final Duration OUTAGE = Duration.ofSeconds(1);

	private static final Duration RECOVERY_LIMIT = Duration.ofSeconds(10);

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
	private BurstTaskOutboxJpaAdapter outbox;

	@Autowired
	private BurstHistoryJpaRepository historyRepository;

	@Test
	void savesAgainOnceTheDatabaseIsBackWithoutRestartingTheApp() throws Exception {
		assertTrue(outbox.saveDetected(detected(), task()));

		sql("ALTER DATABASE " + POSTGRES.getDatabaseName() + " ALLOW_CONNECTIONS false");
		sql("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '"
				+ POSTGRES.getDatabaseName() + "' AND pid <> pg_backend_pid()");

		Thread.sleep(OUTAGE.toMillis());

		assertFalse(outbox.saveDetected(detected(), task()), "장애 중에는 저장을 포기해야 합니다.");

		sql("ALTER DATABASE " + POSTGRES.getDatabaseName() + " ALLOW_CONNECTIONS true");

		Awaitility.await("DB가 돌아오면 앱을 다시 시작하지 않아도 저장이 되살아나야 합니다")
				.atMost(RECOVERY_LIMIT)
				.pollInterval(Duration.ofMillis(200))
				.until(() -> outbox.saveDetected(detected(), task()));
		assertEquals(2, historyRepository.count());
	}

	/**
	 * 앱이 쓰는 데이터베이스가 아닌 postgres 데이터베이스에 관리자로 붙어 SQL을 실행한다.
	 */
	private static void sql(String statement) throws Exception {
		ExecResult result = POSTGRES.execInContainer(
				"psql", "-U", POSTGRES.getUsername(), "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-c", statement);
		assertEquals(0, result.getExitCode(), result.getStderr());
	}

	private static BurstTask task() {
		return new BurstTask("enwiki", "Wikibard", 3L, "stats", 1_700_000_000_000L, null);
	}

	private static BurstHistory detected() {
		return BurstHistory.detected(UUID.randomUUID(), "enwiki", "Wikibard", 3L, 3L, 2L, Instant.now());
	}

}
