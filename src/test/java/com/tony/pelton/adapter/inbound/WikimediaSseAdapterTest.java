package com.tony.pelton.adapter.inbound;

import org.junit.jupiter.api.Test;
import reactor.util.retry.RetryBackoffSpec;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WikimediaSseAdapterTest {

	@Test
	void reconnectSpecUsesTransientErrors() {
		RetryBackoffSpec spec = WikimediaSseAdapter.reconnectSpec();

		assertTrue(spec.isTransientErrors);
		assertEquals(Duration.ofSeconds(1), spec.minBackoff);
		assertEquals(Duration.ofMinutes(1), spec.maxBackoff);
		assertEquals(0.5d, spec.jitterFactor);
	}

}
