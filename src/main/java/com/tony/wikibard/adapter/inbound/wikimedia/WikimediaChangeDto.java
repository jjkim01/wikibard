package com.tony.wikibard.adapter.inbound.wikimedia;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.tony.wikibard.core.model.ArticleEdit;

/**
 * 위키피디아 recentchange SSE JSON.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record WikimediaChangeDto(
		Meta meta,
		Long id,
		String type,
		String title,
		String user,
		Boolean bot,
		String wiki,
		Integer namespace,
		@JsonProperty("server_name") String serverName,
		Length length
) {

	/**
	 * 편집 전후의 문서 길이(바이트). 새 문서는 old가 없다.
	 */
	@JsonIgnoreProperties(ignoreUnknown = true)
	public record Length(
			@JsonProperty("old") Long oldLength,
			@JsonProperty("new") Long newLength
	) {
	}

	@JsonIgnoreProperties(ignoreUnknown = true)
	public record Meta(
			String id
	) {
	}

	public ArticleEdit toDomain() {
		return new ArticleEdit(
				resolveEventId(),
				wiki,
				title,
				user,
				bot != null && bot,
				namespace,
				type,
				resolveChangeSize()
		);
	}

	private Long resolveChangeSize() {
		if (length == null || length.newLength() == null) {
			return null;
		}
		long before = length.oldLength() == null ? 0L : length.oldLength();
		return length.newLength() - before;
	}

	private String resolveEventId() {
		if (meta != null && meta.id() != null) {
			return meta.id();
		}
		return id == null ? null : Long.toString(id);
	}

}
