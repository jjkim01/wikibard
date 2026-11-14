package com.tony.pelton.core.port.out;

import java.util.List;

/**
 * 최근 5분 편집 흐름과 누적 본문 변경을 두 줄 속보로 요약하는 아웃바운드 포트.
 * 요약을 만들 수 없는 정상 상황(설정상 요약 끔, 요약할 재료 없음)에는 빈 문자열을 반환한다.
 * 모델 호출이 실패하면 {@link SummaryUnavailableException}을 던진다.
 */
public interface ArticleSummaryPort {

	String summarize(String wiki, String title, long editCount, List<String> recentComments, String cumulativeDiffText);

	/**
	 * 요약 문자열과 측정된 총 소요시간을 함께 반환한다.
	 * 구현이 구간 시간을 따로 재지 않으면 이 호출에 걸린 시간만 담는다.
	 */
	default ArticleSummaryResult summarizeMeasured(String wiki, String title, long editCount, List<String> recentComments, String cumulativeDiffText) {
		long started = System.nanoTime();
		String text = summarize(wiki, title, editCount, recentComments, cumulativeDiffText);
		long elapsedMs = Math.max(0L, (System.nanoTime() - started) / 1_000_000L);
		return new ArticleSummaryResult(text == null ? "" : text, elapsedMs);
	}

}
