package com.tony.pelton.core.model;

import java.time.Instant;

/**
 * 해커뉴스에 등록된 스토리와 현재 점수.
 *
 * @param id           스토리 식별자
 * @param title        제목
 * @param url          원문 주소
 * @param score        현재 점수
 * @param author       작성자
 * @param createdAt    등록 시각
 * @param commentCount 댓글 수
 */
public record HackerNewsStory(
		long id,
		String title,
		String url,
		int score,
		String author,
		Instant createdAt,
		int commentCount
) {
}
