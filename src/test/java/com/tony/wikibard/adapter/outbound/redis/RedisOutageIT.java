package com.tony.wikibard.adapter.outbound.redis;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import com.tony.wikibard.config.RedisClientConfig;
import com.tony.wikibard.core.model.ArticleEdit;
import com.tony.wikibard.core.port.out.WindowObservation;
import com.tony.wikibard.core.service.EditBurstDetectionService;
import com.tony.wikibard.support.InMemoryBurstTaskOutboxAdapter;
import com.tony.wikibard.support.MutableClock;
import com.tony.wikibard.support.NoopBurstNotificationPort;
import com.tony.wikibard.support.SimpleMeterRegistryConfiguration;
import io.micrometer.core.instrument.MeterRegistry;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.redis.test.autoconfigure.DataRedisTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Redis가 죽거나 응답하지 않아도 판정이 Kafka 편집 이벤트 큐의 처리를 붙잡지 않는지, 되살아나면 판정이 돌아오는지 확인한다.
 *
 * <p>설정이 없던 때는 명령 하나가 Lettuce 기본 타임아웃 60초 동안 큐 처리를 붙잡아, 같은 처리 안에서 나가는 공과
 * 소리까지 멈췄다. 두 가지 장애를 흉내 낸다. 서버가 죽은 경우는 컨테이너는 두고 redis-server 프로세스만 내려 포트가 바뀌지 않게
 * 하고, 응답이 없는 경우는 컨테이너를 일시정지한다. 다른 테스트와 컨테이너를 공유하지 않는다.
 */
@DataRedisTest
@Import({SimpleMeterRegistryConfiguration.class, RedisClientConfig.class})
@Testcontainers
@Tag("integration")
class RedisOutageIT {

	private static final Logger log = LoggerFactory.getLogger(RedisOutageIT.class);

	/** 장애 중 판정 하나가 걸려도 되는 시간. 고치기 전에는 60초였다. */
	private static final Duration PER_EDIT_LIMIT = Duration.ofSeconds(1);

	private static final Duration RECOVERY_LIMIT = Duration.ofSeconds(40);

	private static final int EDITS_DURING_OUTAGE = 10;

	/** /tmp/down 파일이 있는 동안 redis-server를 다시 띄우지 않는다. */
	@Container
	@ServiceConnection(name = "redis")
	static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
		.withExposedPorts(6379)
		.withCommand("sh", "-c",
				"while true; do if [ ! -f /tmp/down ]; then redis-server --save '' --appendonly no; fi; sleep 0.1; done");

	@Autowired
	private StringRedisTemplate redis;

	@Autowired
	private MeterRegistry registry;

	private RedisWindowStateAdapter window;

	private AtomicInteger broadcasts;

	private EditBurstDetectionService service;

	@BeforeEach
	void setUp() {
		window = new RedisWindowStateAdapter(redis, registry);
		broadcasts = new AtomicInteger();
		service = new EditBurstDetectionService(
				window,
				new RedisCooldownAdapter(redis, registry),
				new NoopBurstNotificationPort(),
				new InMemoryBurstTaskOutboxAdapter(),
				event -> broadcasts.incrementAndGet(),
				new MutableClock(Instant.parse("2026-12-02T00:00:00Z")));
		awaitObserved();
	}

	@Test
	void keepsBroadcastingWhileRedisIsDownAndJudgesAgainAfterItReturns() throws Exception {
		exec("touch /tmp/down && (redis-cli shutdown nosave || true)");
		Awaitility.await("redis-server가 내려가야 합니다").atMost(Duration.ofSeconds(10))
			.until(() -> REDIS.execInContainer("redis-cli", "ping").getExitCode() != 0);
		try {
			assertOutageDoesNotBlock("down");
		}
		finally {
			exec("rm -f /tmp/down");
		}
		awaitObserved();
	}

	@Test
	void keepsBroadcastingWhileRedisDoesNotAnswerAndJudgesAgainAfterItResumes() {
		String id = REDIS.getContainerId();
		DockerClientFactory.instance().client().pauseContainerCmd(id).exec();
		try {
			assertOutageDoesNotBlock("paused");
		}
		finally {
			DockerClientFactory.instance().client().unpauseContainerCmd(id).exec();
		}
		awaitObserved();
	}

	private void assertOutageDoesNotBlock(String scenario) {
		double failuresBefore = failures();
		String title = "Outage-" + UUID.randomUUID();
		long slowest = 0L;
		for (int i = 0; i < EDITS_DURING_OUTAGE; i++) {
			long started = System.nanoTime();
			service.detect(new ArticleEdit(scenario + "-" + i, "enwiki", title, "user" + i, false, 0, "edit", null));
			slowest = Math.max(slowest, Duration.ofNanos(System.nanoTime() - started).toMillis());
		}
		log.info("[REDIS-OUTAGE] scenario={} edits={} slowestMs={}", scenario, EDITS_DURING_OUTAGE, slowest);
		assertTrue(slowest < PER_EDIT_LIMIT.toMillis(), "판정 하나가 " + slowest + "ms 걸렸습니다.");
		assertEquals(EDITS_DURING_OUTAGE, broadcasts.get(), "장애 중에도 모든 편집을 방송해야 합니다.");
		assertEquals(failuresBefore + EDITS_DURING_OUTAGE, failures(), "실패한 판정을 지표로 남겨야 합니다.");
	}

	private void awaitObserved() {
		Awaitility.await("Redis가 돌아오면 판정이 다시 동작해야 합니다")
			.atMost(RECOVERY_LIMIT)
			.pollInterval(Duration.ofMillis(200))
			.until(() -> {
				String key = "wiki:burst:window:outage-it:" + UUID.randomUUID();
				long now = System.currentTimeMillis();
				return window.observe(new WindowObservation(
						key, key + ":bot", key + ":user", now, now - 600_000L, "m", "ann", false)).edits() == 1L;
			});
	}

	private double failures() {
		return registry.get(WikibardMeters.REDIS_FAILURES)
			.tag(WikibardMeters.TAG_OPERATION, WikibardMeters.WINDOW_OBSERVE)
			.counter()
			.count();
	}

	private static void exec(String command) throws Exception {
		REDIS.execInContainer("sh", "-c", command);
	}

}
