package com.worker_service.worker_service.processing;

import java.util.Collection;
import java.util.UUID;

import com.worker_service.worker_service.domain.NotificationRepository;
import com.worker_service.worker_service.messaging.NotificationMessage;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class NotificationProcessingService {

	private final NotificationRepository notifications;

	public NotificationProcessingService(NotificationRepository notifications) {
		this.notifications = notifications;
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
	public int currentRetryCount(UUID id) {
		Integer value = notifications.findRetryCount(id);
		return value == null ? 0 : value;
	}

	@Transactional
	public void incrementRetry(UUID id, String reason) {
		notifications.incrementRetry(id, reason);
	}

	@Transactional
	public void markFinalFailed(UUID id, String reason) {
		notifications.markFinalFailed(id, reason);
	}

	@Transactional
	public int markSentBulk(Collection<UUID> ids) {
		if (ids.isEmpty()) {
			return 0;
		}
		return notifications.bulkMarkSent(ids);
	}
}
