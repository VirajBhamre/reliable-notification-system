package com.worker_service.worker_service.idempotency;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class WorkerIdempotencyService {

	private static final int LEASE_MINUTES = 3;
	private static final Instant COMPLETED_LEASE = Instant.parse("9999-12-31T23:59:59Z");

	private final JdbcTemplate jdbc;

	public WorkerIdempotencyService(JdbcTemplate jdbc) {
		this.jdbc = jdbc;
	}

	/**
	 * Atomically claims {@code messageId} for processing. Returns false if another active lease or completed row exists.
	 */
	@Transactional
	public boolean tryClaim(UUID messageId) {
		jdbc.update("DELETE FROM worker_message_idempotency WHERE message_id = ? AND lease_until < now()", messageId);
		List<UUID> inserted = jdbc.query(
				"""
						insert into worker_message_idempotency (message_id, lease_until)
						values (?, now() + (? * interval '1 minute'))
						on conflict (message_id) do update set
							lease_until = excluded.lease_until
						where worker_message_idempotency.lease_until < now()
						returning message_id
						""",
				(rs, rowNum) -> rs.getObject(1, UUID.class),
				messageId,
				LEASE_MINUTES);
		return !inserted.isEmpty();
	}

	@Transactional
	public void releaseClaim(UUID messageId) {
		jdbc.update("DELETE FROM worker_message_idempotency WHERE message_id = ?", messageId);
	}

	@Transactional
	public void markCompleted(UUID messageId) {
		jdbc.update(
				"UPDATE worker_message_idempotency SET lease_until = ? WHERE message_id = ?",
				Timestamp.from(COMPLETED_LEASE),
				messageId);
	}
}
