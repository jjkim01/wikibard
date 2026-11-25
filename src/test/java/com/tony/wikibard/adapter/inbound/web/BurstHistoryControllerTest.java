package com.tony.wikibard.adapter.inbound.web;

import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.model.BurstLevel;
import com.tony.wikibard.core.model.SummaryOutcome;
import com.tony.wikibard.core.model.SummaryStatus;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class BurstHistoryControllerTest {

	private static final UUID ID = UUID.fromString("7b0e5f7e-5c1c-4a3e-9a47-2c2f0f7a1d11");

	private final List<Integer> requestedLimits = new ArrayList<>();

	private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new BurstHistoryController(limit -> {
		requestedLimits.add(limit);
		return List.of(new BurstHistory(
				ID, "enwiki", "Wikibard", BurstLevel.GLOBAL, 5, 4, 3, 2, SummaryStatus.COMPLETED, SummaryOutcome.AI,
				"원인\n전말", 1200L, 1, Instant.parse("2026-11-14T00:00:00Z"), Instant.parse("2026-11-14T00:00:03Z")));
	})).build();

	@Test
	void listsTheRecentBurstsAsJson() throws Exception {
		mvc.perform(get("/api/bursts"))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$[0].id").value(ID.toString()))
				.andExpect(jsonPath("$[0].title").value("Wikibard"))
				.andExpect(jsonPath("$[0].level").value("GLOBAL"))
				.andExpect(jsonPath("$[0].summaryStatus").value("COMPLETED"))
				.andExpect(jsonPath("$[0].summaryOutcome").value("AI"))
				.andExpect(jsonPath("$[0].summary").value("원인\n전말"))
				.andExpect(jsonPath("$[0].summaryElapsedMs").value(1200))
				.andExpect(jsonPath("$[0].detectedAt").value("2026-11-14T00:00:00Z"));
	}

	@Test
	void usesTheDefaultLimitWhenNoneIsGiven() throws Exception {
		mvc.perform(get("/api/bursts"));

		assertEquals(List.of(20), requestedLimits);
	}

	@Test
	void forwardsTheRequestedLimit() throws Exception {
		mvc.perform(get("/api/bursts").param("limit", "5"));

		assertEquals(List.of(5), requestedLimits);
	}

}
