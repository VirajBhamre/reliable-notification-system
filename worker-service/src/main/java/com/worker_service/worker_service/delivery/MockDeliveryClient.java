package com.worker_service.worker_service.delivery;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import com.worker_service.worker_service.config.NotificationProperties;
import com.worker_service.worker_service.domain.NotificationChannel;
import com.worker_service.worker_service.messaging.NotificationMessage;

import org.springframework.stereotype.Component;

@Component
public class MockDeliveryClient {

	private static final Duration TIMEOUT = Duration.ofSeconds(30);

	private final HttpClient httpClient = HttpClient.newBuilder().connectTimeout(TIMEOUT).build();
	private final JsonMapper jsonMapper;
	private final NotificationProperties properties;

	public MockDeliveryClient(JsonMapper jsonMapper, NotificationProperties properties) {
		this.jsonMapper = jsonMapper;
		this.properties = properties;
	}

	public DeliveryOutcome deliver(NotificationMessage message) {
		String base = switch (message.channel()) {
			case EMAIL -> properties.getDelivery().getEmailBaseUrl();
			case SMS -> properties.getDelivery().getSmsBaseUrl();
		};
		String path = message.channel() == NotificationChannel.EMAIL ? "/email/send" : "/sms/send";
		URI uri = URI.create(base.replaceAll("/$", "") + path);

		try {
			String payload = jsonMapper.writeValueAsString(new DeliverRequest(message.notificationId()));
			HttpRequest request = HttpRequest.newBuilder(uri)
				.timeout(TIMEOUT)
				.header("Content-Type", "application/json")
				.POST(HttpRequest.BodyPublishers.ofString(payload))
				.build();
			HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
			return parseResponse(response.statusCode(), response.body());
		}
		catch (IOException | InterruptedException ex) {
			Thread.currentThread().interrupt();
			return new DeliveryOutcome.TemporaryFailure("delivery-io:" + ex.getClass().getSimpleName());
		}
	}

	private DeliveryOutcome parseResponse(int status, String body) {
		if (status >= 500) {
			return new DeliveryOutcome.TemporaryFailure("http-" + status);
		}
		if (status >= 400) {
			return new DeliveryOutcome.PermanentFailure("http-" + status);
		}
		try {
			JsonNode root = jsonMapper.readTree(body);
			boolean ok = root.path("success").asBoolean(false);
			if (ok) {
				return new DeliveryOutcome.Success();
			}
			String code = root.path("code").asText("TEMP");
			if ("PERM".equalsIgnoreCase(code) || "INVALID".equalsIgnoreCase(code)) {
				return new DeliveryOutcome.PermanentFailure(code);
			}
			return new DeliveryOutcome.TemporaryFailure(code);
		}
		catch (Exception ex) {
			return new DeliveryOutcome.TemporaryFailure("bad-response");
		}
	}

	private record DeliverRequest(UUID notificationId) {
	}
}
