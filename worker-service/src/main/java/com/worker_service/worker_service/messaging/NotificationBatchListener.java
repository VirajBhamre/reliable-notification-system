package com.worker_service.worker_service.messaging;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import com.rabbitmq.client.Channel;
import com.worker_service.worker_service.config.NotificationProperties;
import com.worker_service.worker_service.delivery.DeliveryOutcome;
import com.worker_service.worker_service.delivery.MockDeliveryClient;
import com.worker_service.worker_service.domain.NotificationChannel;
import com.worker_service.worker_service.processing.NotificationProcessingService;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

@Component
public class NotificationBatchListener {

	private final JsonMapper jsonMapper;
	private final ExecutorService notificationWorkerExecutor;
	private final MockDeliveryClient deliveryClient;
	private final NotificationProcessingService processingService;
	private final RabbitTemplate rabbitTemplate;
	private final NotificationProperties properties;

	public NotificationBatchListener(JsonMapper jsonMapper, ExecutorService notificationWorkerExecutor,
			MockDeliveryClient deliveryClient, NotificationProcessingService processingService,
			RabbitTemplate rabbitTemplate, NotificationProperties properties) {
		this.jsonMapper = jsonMapper;
		this.notificationWorkerExecutor = notificationWorkerExecutor;
		this.deliveryClient = deliveryClient;
		this.processingService = processingService;
		this.rabbitTemplate = rabbitTemplate;
		this.properties = properties;
	}

	@RabbitListener(queues = "${notification.worker.queue}", containerFactory = "batchListenerContainerFactory")
	public void onBatch(List<Message> messages, Channel channel) throws IOException {
		if (messages == null || messages.isEmpty()) {
			return;
		}

		List<CompletableFuture<ProcessedMessage>> futures = new ArrayList<>();
		for (Message message : messages) {
			futures.add(CompletableFuture.supplyAsync(() -> processSingle(message), notificationWorkerExecutor));
		}
		List<ProcessedMessage> results = futures.stream().map(CompletableFuture::join).toList();

		List<UUID> sentIds = new ArrayList<>();
		for (ProcessedMessage processed : results) {
			if (processed.outcome() instanceof DeliveryOutcome.Success) {
				sentIds.add(processed.message().notificationId());
			}
		}
		if (!sentIds.isEmpty()) {
			processingService.markSentBulk(sentIds);
		}

		for (ProcessedMessage processed : results) {
			long tag = processed.deliveryTag();
			DeliveryOutcome outcome = processed.outcome();
			if (outcome instanceof DeliveryOutcome.Success) {
				channel.basicAck(tag, false);
			}
			else if (outcome instanceof DeliveryOutcome.TemporaryFailure failure) {
				handleTemporaryFailure(processed.message(), failure.reason());
				channel.basicAck(tag, false);
			}
			else if (outcome instanceof DeliveryOutcome.PermanentFailure failure) {
				handlePermanentFailure(processed.message(), failure.reason());
				channel.basicAck(tag, false);
			}
		}
	}

	private ProcessedMessage processSingle(Message message) {
		long tag = message.getMessageProperties().getDeliveryTag();
		try {
			NotificationMessage payload = jsonMapper.readValue(message.getBody(), NotificationMessage.class);
			processingService.markProcessing(payload);
			DeliveryOutcome outcome = deliveryClient.deliver(payload);
			return new ProcessedMessage(payload, outcome, tag);
		}
		catch (JacksonException | IllegalArgumentException ex) {
			return new ProcessedMessage(null, new DeliveryOutcome.PermanentFailure("invalid-payload"), tag);
		}
	}

	private void handleTemporaryFailure(NotificationMessage message, String reason) {
		if (message == null) {
			return;
		}
		int current = processingService.currentRetryCount(message.notificationId());
		if (current >= properties.getRetry().getMaxAttempts()) {
			handlePermanentFailure(message, "max-retries-exceeded");
			return;
		}
		processingService.incrementRetry(message.notificationId(), reason);
		int updated = processingService.currentRetryCount(message.notificationId());
		long ttlMs = computeBackoffMs(updated);
		String retryQueue = retryQueue(message.channel());
		sendJson("", retryQueue, message, ttlMs);
	}

	private void handlePermanentFailure(NotificationMessage message, String reason) {
		if (message == null) {
			return;
		}
		processingService.markFinalFailed(message.notificationId(), reason);
		String dlq = dlqQueue(message.channel());
		sendJson("", dlq, message, null);
	}

	private void sendJson(String exchange, String routingKey, NotificationMessage payload, Long expirationMs) {
		try {
			byte[] body = jsonMapper.writeValueAsBytes(payload);
			MessageProperties props = new MessageProperties();
			props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
			if (expirationMs != null) {
				props.setExpiration(Long.toString(expirationMs));
			}
			rabbitTemplate.send(exchange, routingKey, new Message(body, props));
		}
		catch (JacksonException ex) {
			throw new IllegalStateException(ex);
		}
	}

	private long computeBackoffMs(int retryCountAfterIncrement) {
		long base = properties.getRetry().getTtlBaseMs();
		int exponent = Math.max(0, retryCountAfterIncrement - 1);
		long ttl = base * (1L << Math.min(exponent, 18));
		return Math.min(300_000L, ttl);
	}

	private String retryQueue(NotificationChannel channel) {
		return channel == NotificationChannel.EMAIL ? RabbitNames.EMAIL_RETRY : RabbitNames.SMS_RETRY;
	}

	private String dlqQueue(NotificationChannel channel) {
		return channel == NotificationChannel.EMAIL ? RabbitNames.EMAIL_DLQ : RabbitNames.SMS_DLQ;
	}

	private record ProcessedMessage(NotificationMessage message, DeliveryOutcome outcome, long deliveryTag) {
	}
}
