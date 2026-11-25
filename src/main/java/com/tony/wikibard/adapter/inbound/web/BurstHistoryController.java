package com.tony.wikibard.adapter.inbound.web;

import com.tony.wikibard.core.model.BurstHistory;
import com.tony.wikibard.core.port.in.BurstHistoryQueryUseCase;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@RestController
public class BurstHistoryController {

	private final BurstHistoryQueryUseCase burstHistoryQueryUseCase;

	public BurstHistoryController(BurstHistoryQueryUseCase burstHistoryQueryUseCase) {
		this.burstHistoryQueryUseCase = burstHistoryQueryUseCase;
	}

	@GetMapping("/api/bursts")
	public List<BurstHistoryResponse> recent(
			@RequestParam(name = "limit", defaultValue = "" + BurstHistoryQueryUseCase.DEFAULT_LIMIT) int limit) {
		return burstHistoryQueryUseCase.recent(limit).stream().map(BurstHistoryResponse::from).toList();
	}

	public record BurstHistoryResponse(
			UUID id,
			String wiki,
			String title,
			String level,
			long editCount,
			long humanEditCount,
			long uniqueEditorCount,
			long activeWikiCount,
			String summaryStatus,
			String summaryOutcome,
			String summary,
			Long summaryElapsedMs,
			int summaryAttempts,
			Instant detectedAt,
			Instant summarizedAt) {

		static BurstHistoryResponse from(BurstHistory history) {
			return new BurstHistoryResponse(
					history.id(),
					history.wiki(),
					history.title(),
					history.level().name(),
					history.editCount(),
					history.humanEditCount(),
					history.uniqueEditorCount(),
					history.activeWikiCount(),
					history.summaryStatus().name(),
					history.summaryOutcome() == null ? null : history.summaryOutcome().name(),
					history.summary(),
					history.summaryElapsedMs(),
					history.summaryAttempts(),
					history.detectedAt(),
					history.summarizedAt());
		}

	}

}
