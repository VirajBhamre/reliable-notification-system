package com.worker_service.worker_service.messaging;

import java.util.UUID;

import com.worker_service.worker_service.domain.NotificationChannel;

public record NotificationMessage(UUID notificationId, NotificationChannel channel, String recipient, String body) {
}
