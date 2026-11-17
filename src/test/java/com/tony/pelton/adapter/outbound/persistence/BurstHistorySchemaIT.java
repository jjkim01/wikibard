package com.tony.pelton.adapter.outbound.persistence;

import com.tony.pelton.support.PostgresContainerConfiguration;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import(PostgresContainerConfiguration.class)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
@Tag("integration")
class BurstHistorySchemaIT {

	@Autowired
	private JdbcTemplate jdbc;

	@Test
	void flywayCreatesTheHistoryTableWithItsIndexes() {
		List<String> indexes = jdbc.queryForList(
				"SELECT indexname FROM pg_indexes WHERE tablename = 'burst_history' ORDER BY indexname", String.class);

		assertEquals(List.of(
				"burst_history_pkey",
				"idx_burst_history_detected_at",
				"idx_burst_history_wiki_title_detected_at"), indexes);
	}

	@Test
	void rejectsAnUnknownSummaryStatus() {
		assertThrows(DataIntegrityViolationException.class, () -> insert("UNKNOWN", null));
	}

	@Test
	void rejectsAnUnknownSummaryOutcome() {
		assertThrows(DataIntegrityViolationException.class, () -> insert("FALLBACK", "UNKNOWN"));
	}

	@Test
	void acceptsAPendingRowWithoutAnOutcome() {
		insert("PENDING", null);
	}

	private void insert(String status, String outcome) {
		jdbc.update("""
				INSERT INTO burst_history (id, wiki, title, level, edit_count, human_edit_count,
				    unique_editor_count, active_wiki_count, summary_status, summary_outcome, detected_at)
				VALUES (?, 'enwiki', 'Pelton', 'LOCAL', 3, 3, 2, 1, ?, ?, now())
				""", UUID.randomUUID(), status, outcome);
	}

}
