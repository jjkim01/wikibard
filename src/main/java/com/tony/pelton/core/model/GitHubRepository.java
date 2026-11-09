package com.tony.pelton.core.model;

/**
 * 깃허브 저장소의 스타 수와 메타데이터.
 *
 * @param id          저장소 식별자
 * @param fullName    소유자/저장소 이름
 * @param description 저장소 설명
 * @param url         저장소 주소
 * @param starCount   누적 스타 수
 * @param language    주 사용 언어
 */
public record GitHubRepository(
		long id,
		String fullName,
		String description,
		String url,
		int starCount,
		String language
) {
}
