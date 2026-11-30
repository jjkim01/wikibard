package com.tony.wikibard.adapter.inbound.web;

import com.tony.wikibard.core.model.RetryOutcome;
import com.tony.wikibard.support.RecordingBurstSummaryUseCase;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class SoundscapeControllerTest {

	private static final UUID BURST_ID = UUID.fromString("7b0e5f7e-5c1c-4a3e-9a47-2c2f0f7a1d11");

	private final RecordingBurstSummaryUseCase summaryUseCase = new RecordingBurstSummaryUseCase();

	private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new SoundscapeController(null, summaryUseCase)).build();

	@Test
	void acceptsARetryByBurstIdOnly() throws Exception {
		mvc.perform(retry("{\"burstId\":\"" + BURST_ID + "\"}"))
				.andExpect(status().isAccepted());

		assertEquals(List.of(BURST_ID), summaryUseCase.retried());
	}

	@Test
	void ignoresWikiAndTitleSentByTheClient() throws Exception {
		mvc.perform(retry("""
						{"burstId":"%s","wiki":"attacker.example/?x=wiki","title":"Injected","editCount":999,"stats":"x"}
						""".formatted(BURST_ID)))
				.andExpect(status().isAccepted());

		assertEquals(List.of(BURST_ID), summaryUseCase.retried());
		assertTrue(summaryUseCase.enqueued().isEmpty());
	}

	@Test
	void rejectsARetryWithoutBurstId() throws Exception {
		mvc.perform(retry("{\"wiki\":\"enwiki\",\"title\":\"Wikibard\"}"))
				.andExpect(status().isBadRequest());

		assertTrue(summaryUseCase.retried().isEmpty());
	}

	@Test
	void answersNotFoundForAnUnknownBurst() throws Exception {
		summaryUseCase.answerRetryWith(RetryOutcome.NOT_FOUND);

		mvc.perform(retry("{\"burstId\":\"" + BURST_ID + "\"}"))
				.andExpect(status().isNotFound());
	}

	@Test
	void answersTooManyRequestsWhenTheRequesterIsRateLimited() throws Exception {
		summaryUseCase.answerRetryWith(RetryOutcome.RATE_LIMITED);

		mvc.perform(retry("{\"burstId\":\"" + BURST_ID + "\"}").with(request -> {
					request.setRemoteAddr("203.0.113.7");
					return request;
				}))
				.andExpect(status().isTooManyRequests());

		assertEquals(List.of("203.0.113.7"), summaryUseCase.requesters());
	}

	@Test
	void answersConflictWhenTheBurstCannotBeRetried() throws Exception {
		summaryUseCase.answerRetryWith(RetryOutcome.NOT_RETRYABLE);

		mvc.perform(retry("{\"burstId\":\"" + BURST_ID + "\"}"))
				.andExpect(status().isConflict());
	}

	private static org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder retry(String body) {
		return post("/api/stream/burst/retry").contentType(MediaType.APPLICATION_JSON).content(body);
	}

}
