package com.worker_service.worker_service.processing;

import java.util.List;
import java.util.UUID;

import com.worker_service.worker_service.config.NotificationProperties;
import com.worker_service.worker_service.domain.NotificationRepository;
import com.worker_service.worker_service.messaging.NotificationMessage;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class NotificationProcessingService {

	private final NotificationRepository notifications;
	private final JdbcTemplate jdbc;
	private final NotificationProperties properties;

	public NotificationProcessingService(NotificationRepository notifications, JdbcTemplate jdbc,
			NotificationProperties properties) {
		this.notifications = notifications;
		this.jdbc = jdbc;
		this.properties = properties;
	}

	@Transactional
	public void markProcessing(NotificationMessage message) {
		notifications.ensureProcessing(
				message.notificationId(),
				message.channel().name(),
				message.recipient(),
				message.body());
	}

	@Transactional
	public void markSent(UUID notificationId) {
		notifications.bulkMarkSent(java.util.List.of(notificationId));
	}

	public enum PostFailureStatus {
		RETRYING,
		FINAL_FAILED
	}

	/**
	 * Updates notification row after a failed delivery attempt (permanent or temporary).
	 */
	@Transactional
	public PostFailureStatus applyFailure(UUID notificationId, boolean permanent, String reason) {
		int max = properties.getRetry().getMaxAttempts();
		if (permanent) {
			notifications.markFinalFailed(notificationId, reason);
			return PostFailureStatus.FINAL_FAILED;
		}
		List<String> status = jdbc.query(
				"""
						update notifications set
							retry_count = retry_count + 1,
							status = case when retry_count + 1 >= ? then 'FINAL_FAILED' else 'RETRYING' end,
							failure_reason = case when retry_count + 1 >= ? then 'max-retries-exceeded' else ? end,
							updated_at = now()
						where notification_id = ?
						returning status
						""",
				(rs, rowNum) -> rs.getString(1),
				max,
				max,
				reason,
				notificationId);
		if (status.isEmpty()) {
			return PostFailureStatus.FINAL_FAILED;
		}
		return "FINAL_FAILED".equals(status.get(0)) ? PostFailureStatus.FINAL_FAILED : PostFailureStatus.RETRYING;
	}
}
