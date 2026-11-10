package com.tony.pelton.adapter.inbound.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.tony.pelton.core.model.WikimediaChangeEvent;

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
		boolean bot,
		String wiki
) {

	@JsonIgnoreProperties(ignoreUnknown = true)
	public record Meta(
			String id,
			String uri,
			String dt
	) {
	}

	public WikimediaChangeEvent toDomain() {
		return new WikimediaChangeEvent(
				resolveEventId(),
				wiki,
				title,
				user,
				bot,
				resolveTimestamp(),
				comment
		);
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
