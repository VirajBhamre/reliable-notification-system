package com.api_service.api_service.api;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record NotificationRequest(
		@NotNull NotificationChannel channel,
		@NotBlank String recipient,
		String body) {
}
