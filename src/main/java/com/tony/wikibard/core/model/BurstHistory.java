package com.tony.wikibard.core.model;

import java.time.Instant;
import java.util.UUID;

/**
 * 속보 한 건의 감지부터 요약 결과까지를 남기는 이력.
 *
 * @param summaryOutcome    요약이 끝나기 전에는 null
 * @param summary           AI 요약이 끝나기 전에는 null
 * @param summaryElapsedMs  요약이 끝나기 전에는 null
 * @param summaryAttempts   요약 처리를 시작한 횟수. 수동 재시도도 센다.
 * @param summarizedAt      요약이 끝나기 전에는 null
 */
public record BurstHistory(
		UUID id,
		String wiki,
		String title,
		BurstLevel level,
		long editCount,
		long humanEditCount,
		long uniqueEditorCount,
		long activeWikiCount,
		SummaryStatus summaryStatus,
		SummaryOutcome summaryOutcome,
		String summary,
		Long summaryElapsedMs,
		int summaryAttempts,
		Instant detectedAt,
		Instant summarizedAt) {

	public static BurstHistory detected(
			UUID id,
			String wiki,
			String title,
			BurstLevel level,
			long editCount,
			long humanEditCount,
			long uniqueEditorCount,
			long activeWikiCount,
			Instant detectedAt) {
		return new BurstHistory(id, wiki, title, level, editCount, humanEditCount, uniqueEditorCount,
				activeWikiCount, SummaryStatus.PENDING, null, null, null, 0, detectedAt, null);
	}

}
