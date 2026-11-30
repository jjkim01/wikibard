package com.tony.wikibard.adapter.inbound.wikimedia;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WikimediaChangeDtoTest {

	private final JsonMapper json = JsonMapper.builder().build();

	@Test
	void nullBotBecomesFalse() {
		WikimediaChangeDto dto = json.readValue("""
				{"bot": null, "title": "Wikibard", "wiki": "enwiki", "type": "edit", "namespace": 0}
				""", WikimediaChangeDto.class);

		assertFalse(dto.toDomain().bot());
	}

	@Test
	void missingBotBecomesFalse() {
		WikimediaChangeDto dto = json.readValue("""
				{"title": "Wikibard", "wiki": "enwiki", "type": "edit", "namespace": 0, "minor": true}
				""", WikimediaChangeDto.class);

		assertFalse(dto.toDomain().bot());
	}

	@Test
	void readsServerName() {
		WikimediaChangeDto dto = json.readValue("""
				{"server_name":"en.wikipedia.org","wiki":"enwiki"}
				""", WikimediaChangeDto.class);

		assertEquals("en.wikipedia.org", dto.serverName());
	}

	@Test
	void changeSizeIsNewLengthMinusOldLength() {
		WikimediaChangeDto dto = json.readValue("""
				{"title": "Wikibard", "wiki": "enwiki", "type": "edit", "namespace": 0, "length": {"old": 1200, "new": 950}}
				""", WikimediaChangeDto.class);

		assertEquals(-250L, dto.toDomain().changeSize());
	}

	@Test
	void newPageChangeSizeIsWholeLength() {
		WikimediaChangeDto dto = json.readValue("""
				{"title": "Wikibard", "wiki": "enwiki", "type": "new", "namespace": 0, "length": {"new": 640}}
				""", WikimediaChangeDto.class);

		assertEquals(640L, dto.toDomain().changeSize());
	}

	@Test
	void missingLengthLeavesChangeSizeEmpty() {
		WikimediaChangeDto dto = json.readValue("""
				{"title": "Wikibard", "wiki": "enwiki", "type": "edit", "namespace": 0}
				""", WikimediaChangeDto.class);

		assertNull(dto.toDomain().changeSize());
	}

	@Test
	void trueBotStaysTrue() {
		WikimediaChangeDto dto = json.readValue("""
				{"bot": true, "title": "Wikibard", "wiki": "enwiki", "type": "edit", "namespace": 0}
				""", WikimediaChangeDto.class);

		assertTrue(dto.toDomain().bot());
	}

}
