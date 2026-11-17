package com.tony.pelton.adapter.outbound;

import com.tony.pelton.core.model.WikimediaChangeEvent;
import com.tony.pelton.core.service.WikimediaStreamService;
import com.tony.pelton.support.CountingStringRedisTemplate;
import com.tony.pelton.support.MutableClock;
import com.tony.pelton.support.NoopNotificationPort;
import com.tony.pelton.support.RecordingBurstHistoryPort;
import com.tony.pelton.support.RecordingBurstSummaryUseCase;
import com.tony.pelton.support.TestcontainersConfiguration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.redis.test.autoconfigure.DataRedisTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DataRedisTest
@Import(TestcontainersConfiguration.class)
@Tag("integration")
class RedisRoundTripIT {

	private static final Logger log = LoggerFactory.getLogger(RedisRoundTripIT.class);

	@Autowired
	private RedisConnectionFactory connectionFactory;

	private CountingStringRedisTemplate redis;

	private StringRedisTemplate stats;

	private WikimediaStreamService service;

	@BeforeEach
	void setUp() {
		redis = new CountingStringRedisTemplate(connectionFactory);
		stats = new StringRedisTemplate(connectionFactory);
		stats.afterPropertiesSet();
		service = new WikimediaStreamService(
				new RedisWindowStateAdapter(redis),
				new RedisCooldownAdapter(redis),
				new NoopNotificationPort(),
				new RecordingBurstHistoryPort(),
				new RecordingBurstSummaryUseCase(),
				event -> {
				},
				new MutableClock(Instant.parse("2026-11-14T00:00:00Z")));
		service.process(edit("warmup-" + UUID.randomUUID(), "ann", false, "warmup"));
		new RedisCooldownAdapter(redis).tryAcquire("wiki:burst:cooldown:warmup:" + UUID.randomUUID(), 0L, 300_000L);
		redis.reset();
	}

	@Test
	void countsRoundTripsForAQuietHumanEdit() {
		assertRoundTrips("a", 1, edit(title(), "ann", false, "a-1"));
	}

	@Test
	void countsRoundTripsForAQuietBotEdit() {
		assertRoundTrips("b", 1, edit(title(), "bot", true, "b-1"));
	}

	@Test
	void countsRoundTripsForTheEditThatOpensABurst() {
		String title = title();
		service.process(edit(title, "ann", false, "c-1"));
		service.process(edit(title, "bea", false, "c-2"));
		assertRoundTrips("c", 2, edit(title, "ann", false, "c-3"));
	}

	@Test
	void countsRoundTripsForAnEditDuringCooldown() {
		String title = title();
		service.process(edit(title, "ann", false, "d-1"));
		service.process(edit(title, "bea", false, "d-2"));
		service.process(edit(title, "ann", false, "d-3"));
		assertRoundTrips("d", 2, edit(title, "bea", false, "d-4"));
	}

	private void assertRoundTrips(String scenario, int expected, WikimediaChangeEvent event) {
		stats.execute((RedisCallback<Object>) connection -> {
			connection.execute("CONFIG", "RESETSTAT".getBytes(StandardCharsets.UTF_8));
			return null;
		});
		redis.reset();
		service.process(event);
		int count = redis.count();
		log.info("[REDIS-ROUNDTRIP] scenario={} count={}", scenario, count);
		assertEquals(expected, count);
		assertEvalShaOnly(expected);
	}

	private void assertEvalShaOnly(int expectedCalls) {
		Properties commandStats = stats.execute((RedisCallback<Properties>) connection -> connection.serverCommands().info("commandstats"));
		assertNotNull(commandStats);
		assertNull(commandStats.getProperty("cmdstat_eval"), commandStats.toString());
		String evalsha = commandStats.getProperty("cmdstat_evalsha");
		assertNotNull(evalsha, commandStats.toString());
		assertTrue(evalsha.startsWith("calls=" + expectedCalls + ","), evalsha);
	}

	private static String title() {
		return "RoundTrip-" + UUID.randomUUID();
	}

	private static WikimediaChangeEvent edit(String title, String user, boolean bot, String eventId) {
		return new WikimediaChangeEvent(eventId, "enwiki", title, user, bot, Instant.parse("2026-11-14T00:00:00Z"), "요약", 0, "edit", "https://en.wikipedia.org/wiki/" + title);
	}

}
