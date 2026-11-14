package com.tony.pelton.adapter.outbound;

import com.tony.pelton.core.model.WikimediaChangeEvent;
import com.tony.pelton.core.service.WikimediaStreamService;
import com.tony.pelton.support.CountingStringRedisTemplate;
import com.tony.pelton.support.MutableClock;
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

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

@DataRedisTest
@Import(TestcontainersConfiguration.class)
@Tag("integration")
class RedisRoundTripIT {

	private static final Logger log = LoggerFactory.getLogger(RedisRoundTripIT.class);

	@Autowired
	private RedisConnectionFactory connectionFactory;

	private CountingStringRedisTemplate redis;

	private WikimediaStreamService service;

	@BeforeEach
	void setUp() {
		redis = new CountingStringRedisTemplate(connectionFactory);
		service = new WikimediaStreamService(
				new RedisWindowStateAdapter(redis),
				new RedisCooldownAdapter(redis),
				message -> {
				},
				task -> {
				},
				new MutableClock(Instant.parse("2026-11-14T00:00:00Z")));
		service.process(edit("warmup-" + UUID.randomUUID(), "ann", false, "warmup"));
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
		redis.reset();
		service.process(event);
		int count = redis.count();
		log.info("[REDIS-ROUNDTRIP] scenario={} count={}", scenario, count);
		assertEquals(expected, count);
	}

	private static String title() {
		return "RoundTrip-" + UUID.randomUUID();
	}

	private static WikimediaChangeEvent edit(String title, String user, boolean bot, String eventId) {
		return new WikimediaChangeEvent(eventId, "enwiki", title, user, bot, Instant.parse("2026-11-14T00:00:00Z"), "요약", 0, "edit", "https://en.wikipedia.org/wiki/" + title);
	}

}
