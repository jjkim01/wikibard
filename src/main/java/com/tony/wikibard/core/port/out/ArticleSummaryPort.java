package com.tony.wikibard.core.port.out;

/**
 * 최근 10분 편집 흐름과 누적 본문 변경을 두 줄 속보로 요약하는 아웃바운드 포트.
 * 요약을 만들 수 없는 정상 상황(설정상 요약 끔, 요약할 재료 없음)에는 빈 텍스트를 담아 반환한다.
 * 모델 호출이 실패하면 {@link SummaryUnavailableException}을 던진다.
 */
public interface ArticleSummaryPort {

	ArticleSummaryResult summarize(String wiki, String title, long editCount);

}
