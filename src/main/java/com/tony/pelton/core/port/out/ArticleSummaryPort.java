package com.tony.pelton.core.port.out;

import java.util.List;

/**
 * 최근 5분 편집 흐름과 누적 본문 변경을 두 줄 속보로 요약하는 아웃바운드 포트.
 * 호출에 실패하거나 요약을 만들지 못하면 빈 문자열을 반환한다.
 */
public interface ArticleSummaryPort {

	String summarize(String wiki, String title, long editCount, List<String> recentComments, String cumulativeDiffText);

}
