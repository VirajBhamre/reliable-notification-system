package com.worker_service.worker_service.messaging;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.worker_service.worker_service.config.NotificationProperties;
import com.worker_service.worker_service.delivery.AsyncMockDeliveryClient;
import com.worker_service.worker_service.delivery.DeliveryOutcome;
import com.worker_service.worker_service.domain.NotificationChannel;
import com.worker_service.worker_service.idempotency.WorkerIdempotencyService;
import com.worker_service.worker_service.processing.NotificationProcessingService;
import com.worker_service.worker_service.processing.NotificationProcessingService.PostFailureStatus;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import reactor.core.scheduler.Schedulers;

@Component
public class NotificationBatchListener {

	public static final String HEADER_RETRY_COUNT = "x-retry-count";

	private final JsonMapper jsonMapper;
	private final Semaphore maxInFlight;
	private final AsyncMockDeliveryClient deliveryClient;
	private final NotificationProcessingService processingService;
	private final WorkerIdempotencyService idempotency;
	private final NotificationProperties properties;
	private final MeterRegistry meterRegistry;
	private final ConcurrentLinkedQueue<AckTask> ackQueue = new ConcurrentLinkedQueue<>();
	private final ConcurrentHashMap<String, InFlightRequest> inFlightMap = new ConcurrentHashMap<>();
	private final Timer processingTimer;

	public NotificationBatchListener(JsonMapper jsonMapper, Semaphore workerDeliverySemaphore,
			AsyncMockDeliveryClient deliveryClient, NotificationProcessingService processingService,
			WorkerIdempotencyService idempotency, NotificationProperties properties, MeterRegistry meterRegistry) {
		this.jsonMapper = jsonMapper;
		this.maxInFlight = workerDeliverySemaphore;
		this.deliveryClient = deliveryClient;
		this.processingService = processingService;
		this.idempotency = idempotency;
		this.properties = properties;
		this.meterRegistry = meterRegistry;
		this.processingTimer = Timer.builder("notification.worker.delivery.latency")
			.description("Time from claim to completion enqueue")
			.tag("channel", properties.getWorker().getChannel())
			.publishPercentileHistogram()
			.register(meterRegistry);
		Gauge.builder("notification.worker.inflight.map.size", inFlightMap, Map::size)
			.description("In-flight requests tracked")
			.tag("channel", properties.getWorker().getChannel())
			.register(meterRegistry);
		Gauge.builder("notification.worker.semaphore.available", maxInFlight, Semaphore::availablePermits)
			.description("Remaining delivery permits")
			.tag("channel", properties.getWorker().getChannel())
			.register(meterRegistry);
	}

	@RabbitListener(queues = "${notification.worker.queue}", containerFactory = "batchListenerContainerFactory")
	public void onBatch(List<Message> messages, Channel channel) throws IOException, InterruptedException {
		if (messages == null || messages.isEmpty()) {
			return;
		}
		CountDownLatch latch = new CountDownLatch(messages.size());
		for (Message message : messages) {
			dispatch(message, latch);
		}
		latch.await();
		AckTask task;
		while ((task = ackQueue.poll()) != null) {
			executeAckTask(channel, task);
		}
	}

	private void dispatch(Message message, CountDownLatch latch) {
		long tag = message.getMessageProperties().getDeliveryTag();
		final NotificationMessage payload;
		try {
			payload = jsonMapper.readValue(message.getBody(), NotificationMessage.class);
		}
		catch (JacksonException | IllegalArgumentException ex) {
			enqueuePoison(message, latch);
			return;
		}
		int retryHeader = readRetryHeader(message.getMessageProperties());
		Schedulers.boundedElastic().schedule(() -> runAsyncPipeline(message, payload, tag, retryHeader, latch));
	}

	private void enqueuePoison(Message message, CountDownLatch latch) {
		String dlq = dlqQueue();
		AMQP.BasicProperties props = buildRepublishProps(message.getMessageProperties(), readRetryHeader(message.getMessageProperties()), 0L);
		ackQueue.offer(AckTask.republishThenAck(message.getMessageProperties().getDeliveryTag(), dlq, props, message.getBody()));
		meterRegistry.counter("notification.worker.routing", "channel", properties.getWorker().getChannel(), "kind", "dlq_parse_error").increment();
		latch.countDown();
	}

	private void runAsyncPipeline(Message message, NotificationMessage payload, long tag, int retryHeader, CountDownLatch latch) {
		try {
			maxInFlight.acquire();
		}
		catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
			ackQueue.offer(AckTask.ackOnly(tag));
			latch.countDown();
			return;
		}

		final boolean claimed;
		try {
			claimed = idempotency.tryClaim(payload.notificationId());
		}
		catch (RuntimeException ex) {
			maxInFlight.release();
			ackQueue.offer(AckTask.ackOnly(tag));
			meterRegistry.counter("notification.worker.errors", "channel", properties.getWorker().getChannel(), "stage", "tryClaim").increment();
			latch.countDown();
			return;
		}

		if (!claimed) {
			maxInFlight.release();
			ackQueue.offer(AckTask.ackOnly(tag));
			meterRegistry.counter("notification.worker.idempotent.duplicate", "channel", properties.getWorker().getChannel()).increment();
			latch.countDown();
			return;
		}

		String inflightKey = inflightKey(tag);
		InFlightRequest inflight = new InFlightRequest(inflightKey, tag, retryHeader, payload.channel());
		inFlightMap.put(inflightKey, inflight);
		long startNs = System.nanoTime();

		int maxAttempts = properties.getRetry().getMaxAttempts();
		if (retryHeader >= maxAttempts) {
			try {
				processingService.markProcessing(payload);
				processingService.applyFailure(payload.notificationId(), true, "max-retry-header-exhausted");
				idempotency.markCompleted(payload.notificationId());
				byte[] body = jsonMapper.writeValueAsBytes(payload);
				AMQP.BasicProperties props = buildRepublishProps(message.getMessageProperties(), retryHeader, 0L);
				ackQueue.offer(AckTask.republishThenAck(tag, dlqQueue(), props, body));
				meterRegistry.counter("notification.worker.routing", "channel", properties.getWorker().getChannel(), "kind", "dlq_header_exhausted").increment();
			}
			catch (Exception ex) {
				ackQueue.offer(AckTask.ackOnly(tag));
			}
			finally {
				inFlightMap.remove(inflightKey);
				maxInFlight.release();
				processingTimer.record(System.nanoTime() - startNs, TimeUnit.NANOSECONDS);
				latch.countDown();
			}
			return;
		}

		try {
			processingService.markProcessing(payload);
		}
		catch (Exception ex) {
			idempotency.releaseClaim(payload.notificationId());
			ackQueue.offer(AckTask.ackOnly(tag));
			inFlightMap.remove(inflightKey);
			maxInFlight.release();
			processingTimer.record(System.nanoTime() - startNs, TimeUnit.NANOSECONDS);
			latch.countDown();
			return;
		}

		deliveryClient.deliver(payload).subscribe(outcome -> {
			if (!inflight.completed().compareAndSet(false, true)) {
				return;
			}
			try {
				handleOutcome(message, payload, tag, retryHeader, outcome);
			}
			finally {
				inFlightMap.remove(inflightKey);
				maxInFlight.release();
				processingTimer.record(System.nanoTime() - startNs, TimeUnit.NANOSECONDS);
				latch.countDown();
			}
		}, error -> {
			if (!inflight.completed().compareAndSet(false, true)) {
				return;
			}
			try {
				handleOutcome(message, payload, tag, retryHeader, new DeliveryOutcome.TemporaryFailure("async-error"));
			}
			finally {
				inFlightMap.remove(inflightKey);
				maxInFlight.release();
				processingTimer.record(System.nanoTime() - startNs, TimeUnit.NANOSECONDS);
				latch.countDown();
			}
		});
	}

	private void handleOutcome(Message message, NotificationMessage payload, long tag, int retryHeader, DeliveryOutcome outcome) {
		try {
			if (outcome instanceof DeliveryOutcome.Success) {
				processingService.markSent(payload.notificationId());
				idempotency.markCompleted(payload.notificationId());
				ackQueue.offer(AckTask.ackOnly(tag));
				meterRegistry.counter("notification.messages.processed", "channel", payload.channel().name(), "outcome", "success").increment();
				return;
			}

			boolean permanent = outcome instanceof DeliveryOutcome.PermanentFailure;
			String reason = permanent ? ((DeliveryOutcome.PermanentFailure) outcome).reason()
					: ((DeliveryOutcome.TemporaryFailure) outcome).reason();
			boolean circuitStall = reason != null && reason.contains("circuit-open");
			PostFailureStatus post = processingService.applyFailure(payload.notificationId(), permanent, reason);

			if (post == PostFailureStatus.FINAL_FAILED) {
				idempotency.markCompleted(payload.notificationId());
				byte[] body = jsonMapper.writeValueAsBytes(payload);
				AMQP.BasicProperties props = buildRepublishProps(message.getMessageProperties(), retryHeader, 0L);
				ackQueue.offer(AckTask.republishThenAck(tag, dlqQueue(), props, body));
				meterRegistry.counter("notification.worker.routing", "channel", properties.getWorker().getChannel(), "kind", "dlq").increment();
				meterRegistry.counter("notification.messages.processed", "channel", payload.channel().name(), "outcome", "permanent_or_exhausted").increment();
				return;
			}

			idempotency.releaseClaim(payload.notificationId());
			int nextHeader = retryHeader + 1;
			long ttl = circuitStall ? Math.max(backoffMsForNextAttempt(nextHeader), 60_000L) : backoffMsForNextAttempt(nextHeader);
			AMQP.BasicProperties props = buildRepublishProps(message.getMessageProperties(), nextHeader, ttl);
			byte[] body = jsonMapper.writeValueAsBytes(payload);
			ackQueue.offer(AckTask.republishThenAck(tag, retryQueue(), props, body));
			meterRegistry.counter("notification.worker.routing", "channel", properties.getWorker().getChannel(), "kind", "retry").increment();
			meterRegistry.counter("notification.messages.processed", "channel", payload.channel().name(), "outcome", "temporary_failure").increment();
		}
		catch (Exception ex) {
			ackQueue.offer(AckTask.ackOnly(tag));
		}
	}

	private void executeAckTask(Channel channel, AckTask task) throws IOException {
		switch (task.action()) {
			case ACK_ONLY -> channel.basicAck(task.deliveryTag(), false);
			case REPUBLISH_THEN_ACK -> {
				channel.basicPublish("", task.republishQueue(), task.republishProps(), task.republishBody());
				channel.basicAck(task.deliveryTag(), false);
			}
		}
	}

	private AMQP.BasicProperties buildRepublishProps(MessageProperties springProps, int retryHeader, long ttlMs) {
		Map<String, Object> headers = new HashMap<>();
		if (springProps.getHeaders() != null) {
			headers.putAll(springProps.getHeaders());
		}
		headers.put(HEADER_RETRY_COUNT, retryHeader);
		AMQP.BasicProperties.Builder b = new AMQP.BasicProperties.Builder().contentType(MessageProperties.CONTENT_TYPE_JSON)
			.deliveryMode(2)
			.headers(headers);
		if (ttlMs > 0) {
			b.expiration(Long.toString(ttlMs));
		}
		return b.build();
	}

	private int readRetryHeader(MessageProperties props) {
		Object v = props.getHeaders() == null ? null : props.getHeaders().get(HEADER_RETRY_COUNT);
		if (v == null) {
			return 0;
		}
		if (v instanceof Number n) {
			return n.intValue();
		}
		try {
			return Integer.parseInt(v.toString());
		}
		catch (NumberFormatException ex) {
			return 0;
		}
	}

	private long backoffMsForNextAttempt(int nextRetryHeader) {
		int step = Math.min(Math.max(nextRetryHeader, 1), 4);
		long base = switch (step) {
			case 1 -> 1_000L;
			case 2 -> 5_000L;
			case 3 -> 15_000L;
			default -> 30_000L;
		};
		double jitter = 0.85 + ThreadLocalRandom.current().nextDouble() * 0.3;
		return (long) (base * jitter);
	}

	private String retryQueue() {
		return workerChannel() == NotificationChannel.EMAIL ? RabbitNames.EMAIL_RETRY : RabbitNames.SMS_RETRY;
	}

	private String dlqQueue() {
		return workerChannel() == NotificationChannel.EMAIL ? RabbitNames.EMAIL_DLQ : RabbitNames.SMS_DLQ;
	}

	private NotificationChannel workerChannel() {
		return "SMS".equalsIgnoreCase(properties.getWorker().getChannel()) ? NotificationChannel.SMS : NotificationChannel.EMAIL;
	}

	private String inflightKey(long deliveryTag) {
		return properties.getWorker().getQueue() + ":" + deliveryTag;
	}
}
