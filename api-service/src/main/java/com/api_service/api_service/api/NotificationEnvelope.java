package com.api_service.api_service.api;

import java.util.UUID;

public record NotificationEnvelope(UUID notificationId, NotificationChannel channel, String recipient, String body) {
}
