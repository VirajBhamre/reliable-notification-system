package com.api_service.api_service.api;

import java.util.UUID;

import jakarta.validation.Valid;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/notifications")
@Tag(name = "Notifications", description = "Enqueue notifications for asynchronous delivery")
public class NotificationController {

	private final NotificationPublisher publisher;

	public NotificationController(NotificationPublisher publisher) {
		this.publisher = publisher;
	}

	@PostMapping
	@ResponseStatus(HttpStatus.ACCEPTED)
	@Operation(
			summary = "Enqueue a notification",
			description = "Validates the request, assigns a `notificationId`, publishes to RabbitMQ (`email.main` or `sms.main`), returns **202 Accepted** without writing to PostgreSQL.")
	@ApiResponse(
			responseCode = "202",
			description = "Accepted for processing",
			content = @Content(schema = @Schema(implementation = NotificationAcceptedResponse.class)))
	@ApiResponse(responseCode = "400", description = "Validation error")
	public NotificationAcceptedResponse enqueue(@Valid @RequestBody NotificationRequest request) {
		UUID id = request.notificationId() != null ? request.notificationId() : UUID.randomUUID();
		NotificationEnvelope envelope = new NotificationEnvelope(id, request.channel(), request.recipient(), request.body());
		publisher.publish(envelope);
		return new NotificationAcceptedResponse(id);
	}
}
