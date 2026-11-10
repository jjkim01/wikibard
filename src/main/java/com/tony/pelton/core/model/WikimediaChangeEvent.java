package com.tony.pelton.core.model;

import java.time.Instant;

/**
 * 위키피디아 실시간 문서 편집 이벤트.
 *
 * @param eventId   이벤트 식별자
 * @param wiki      위키 식별자 (예: enwiki)
 * @param title     편집된 문서 제목
 * @param user      편집한 사용자
 * @param bot       봇 계정 여부
 * @param timestamp 편집 시각
 * @param comment   편집 요약
 * @param namespace 위키 네임스페이스. 0이면 본문
 * @param type      변경 종류 (edit, new 등)
 * @param url       문서 주소
 */
public record WikimediaChangeEvent(
		String eventId,
		String wiki,
		String title,
		String user,
		boolean bot,
		Instant timestamp,
		String comment,
		Integer namespace,
		String type,
		String url
) {
}
