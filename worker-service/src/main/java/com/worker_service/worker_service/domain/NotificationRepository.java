package com.worker_service.worker_service.domain;

import java.util.Collection;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface NotificationRepository extends JpaRepository<NotificationEntity, UUID> {

	@Modifying
	@Query(value = """
			insert into notifications (notification_id, channel, recipient, body, status, retry_count, created_at, updated_at)
			values (:id, :channel, :recipient, :body, 'PROCESSING', 0, now(), now())
			on conflict (notification_id) do update set status = 'PROCESSING', updated_at = now()
			""", nativeQuery = true)
	int ensureProcessing(@Param("id") UUID id, @Param("channel") String channel, @Param("recipient") String recipient,
			@Param("body") String body);

	@Modifying(clearAutomatically = true, flushAutomatically = true)
	@Query(value = "update notifications set status = 'SENT', updated_at = now() where notification_id in (:ids)", nativeQuery = true)
	int bulkMarkSent(@Param("ids") Collection<UUID> ids);

	@Modifying(clearAutomatically = true, flushAutomatically = true)
	@Query(value = """
			update notifications
			set retry_count = retry_count + 1,
			    status = 'RETRYING',
			    failure_reason = :reason,
			    updated_at = now()
			where notification_id = :id
			""", nativeQuery = true)
	int incrementRetry(@Param("id") UUID id, @Param("reason") String reason);

	@Query(value = "select retry_count from notifications where notification_id = :id", nativeQuery = true)
	Integer findRetryCount(@Param("id") UUID id);

	@Modifying(clearAutomatically = true, flushAutomatically = true)
	@Query(value = """
			update notifications
			set status = 'FINAL_FAILED',
			    failure_reason = :reason,
			    updated_at = now()
			where notification_id = :id
			""", nativeQuery = true)
	int markFinalFailed(@Param("id") UUID id, @Param("reason") String reason);
}
