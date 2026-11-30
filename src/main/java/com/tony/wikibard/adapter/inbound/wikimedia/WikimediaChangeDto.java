package com.tony.wikibard.adapter.inbound.wikimedia;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.tony.wikibard.core.model.ArticleEdit;

import java.time.Instant;

/**
 * 위키피디아 recentchange SSE JSON.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record WikimediaChangeDto(
		Meta meta,
		Long id,
		String type,
		String title,
		String comment,
		Long timestamp,
		String user,
		Boolean bot,
		String wiki,
		Integer namespace,
		@JsonProperty("title_url") String titleUrl,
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
			String id,
			String uri,
			String dt
	) {
	}

	public ArticleEdit toDomain() {
		return new ArticleEdit(
				resolveEventId(),
				wiki,
				title,
				user,
				bot != null && bot,
				resolveTimestamp(),
				comment,
				namespace,
				type,
				resolveUrl(),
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

	private String resolveUrl() {
		if (titleUrl != null && !titleUrl.isBlank()) {
			return titleUrl;
		}
		if (meta != null && meta.uri() != null && !meta.uri().isBlank()) {
			return meta.uri();
		}
		return assembleUrl(wiki, title);
	}

	private static String assembleUrl(String wiki, String title) {
		if (wiki == null || wiki.isBlank() || title == null || title.isBlank()) {
			return null;
		}
		String slug = title.replace(' ', '_');
		return "https://" + hostOf(wiki) + "/wiki/" + slug;
	}

	private static String hostOf(String wiki) {
		if ("commonswiki".equals(wiki)) {
			return "commons.wikimedia.org";
		}
		if ("wikidatawiki".equals(wiki)) {
			return "www.wikidata.org";
		}
		if (wiki.endsWith("wiki") && wiki.length() > 4) {
			return wiki.substring(0, wiki.length() - 4) + ".wikipedia.org";
		}
		return wiki + ".org";
	}

	private String resolveEventId() {
		if (meta != null && meta.id() != null) {
			return meta.id();
		}
		return id == null ? null : Long.toString(id);
	}

	private Instant resolveTimestamp() {
		if (timestamp != null) {
			return Instant.ofEpochSecond(timestamp);
		}
		if (meta != null && meta.dt() != null && !meta.dt().isBlank()) {
			return Instant.parse(meta.dt());
		}
		return null;
	}

}
