package com.worker_service.worker_service.delivery;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import com.worker_service.worker_service.config.NotificationProperties;
import com.worker_service.worker_service.domain.NotificationChannel;
import com.worker_service.worker_service.messaging.NotificationMessage;

import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;

import reactor.core.publisher.Mono;

@Component
public class AsyncMockDeliveryClient {

	private static final Duration HTTP_TIMEOUT = Duration.ofSeconds(5);

	private final WebClient webClient;
	private final JsonMapper jsonMapper;
	private final NotificationProperties properties;
	private final CircuitBreakerRegistry circuitBreakerRegistry;

	public AsyncMockDeliveryClient(WebClient deliveryWebClient, JsonMapper jsonMapper, NotificationProperties properties,
			CircuitBreakerRegistry circuitBreakerRegistry) {
		this.webClient = deliveryWebClient;
		this.jsonMapper = jsonMapper;
		this.properties = properties;
		this.circuitBreakerRegistry = circuitBreakerRegistry;
	}

	public Mono<DeliveryOutcome> deliver(NotificationMessage message) {
		CircuitBreaker cb = circuitBreakerRegistry.circuitBreaker(circuitName(message.channel()));
		String uri = baseUrl(message.channel()) + pathFor(message.channel());
		String jsonBody;
		try {
			jsonBody = buildJsonBody(message);
		}
		catch (JacksonException ex) {
			return Mono.just(new DeliveryOutcome.PermanentFailure("serialize-payload"));
		}

		Mono<DeliveryOutcome> call = Mono.defer(() -> webClient.post()
			.uri(uri)
			.contentType(MediaType.APPLICATION_JSON)
			.bodyValue(jsonBody)
			.retrieve()
			.bodyToMono(String.class)
			.map(this::parseResponse)
			.timeout(HTTP_TIMEOUT))
			.transformDeferred(CircuitBreakerOperator.of(cb));

		return call.onErrorResume(CallNotPermittedException.class,
				e -> Mono.just(new DeliveryOutcome.TemporaryFailure("circuit-open")))
			.onErrorResume(WebClientResponseException.class, e -> {
				int code = e.getStatusCode().value();
				if (code >= 500) {
					return Mono.just(new DeliveryOutcome.TemporaryFailure("http-" + code));
				}
				if (code >= 400) {
					return Mono.just(new DeliveryOutcome.PermanentFailure("http-" + code));
				}
				return Mono.just(new DeliveryOutcome.TemporaryFailure("http-" + code));
			})
			.onErrorResume(java.util.concurrent.TimeoutException.class,
					e -> Mono.just(new DeliveryOutcome.TemporaryFailure("timeout")))
			.onErrorResume(throwable -> Mono.just(new DeliveryOutcome.TemporaryFailure(
					"delivery-error:" + throwable.getClass().getSimpleName())));
	}

	private String buildJsonBody(NotificationMessage message) throws JacksonException {
		Map<String, Object> payload = new LinkedHashMap<>();
		payload.put("recipient", message.recipient() == null ? "" : message.recipient());
		payload.put("body", message.body() == null ? "" : message.body());
		Map<String, Object> root = new LinkedHashMap<>();
		root.put("messageId", message.notificationId().toString());
		root.put("payload", payload);
		return jsonMapper.writeValueAsString(root);
	}

	private String circuitName(NotificationChannel channel) {
		return channel == NotificationChannel.EMAIL ? "mockEmail" : "mockSms";
	}

	private String baseUrl(NotificationChannel channel) {
		String base = channel == NotificationChannel.EMAIL ? properties.getDelivery().getEmailBaseUrl()
				: properties.getDelivery().getSmsBaseUrl();
		return base.replaceAll("/$", "");
	}

	private String pathFor(NotificationChannel channel) {
		return channel == NotificationChannel.EMAIL ? "/send-email" : "/send-sms";
	}

	private DeliveryOutcome parseResponse(String body) {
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
}
