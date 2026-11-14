package com.tony.pelton.adapter.outbound;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InMemoryCooldownAdapterTest {

	@Test
	void staysClosedUntilTheStoredInstantAndReopensAtThatInstant() {
		InMemoryCooldownAdapter adapter = new InMemoryCooldownAdapter();
		long now = 1_000L;

		assertTrue(adapter.tryAcquire("k", now, 300_000L));
		assertFalse(adapter.tryAcquire("k", now + 299_999L, 300_000L));
		assertTrue(adapter.tryAcquire("k", now + 300_000L, 300_000L));
	}

}
