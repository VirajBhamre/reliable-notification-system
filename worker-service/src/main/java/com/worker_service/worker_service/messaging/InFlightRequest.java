package com.worker_service.worker_service.messaging;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;

import com.worker_service.worker_service.domain.NotificationChannel;

public final class InFlightRequest {

	private final String key;
	private final long deliveryTag;
	private final int retryHeaderCount;
	private final Instant startTime;
	private final AtomicBoolean completed = new AtomicBoolean(false);
	private final NotificationChannel channel;

	public InFlightRequest(String key, long deliveryTag, int retryHeaderCount, NotificationChannel channel) {
		this.key = key;
		this.deliveryTag = deliveryTag;
		this.retryHeaderCount = retryHeaderCount;
		this.channel = channel;
		this.startTime = Instant.now();
	}

	public String key() {
		return key;
	}

	public long deliveryTag() {
		return deliveryTag;
	}

	public int retryHeaderCount() {
		return retryHeaderCount;
	}

	public Instant startTime() {
		return startTime;
	}

	public NotificationChannel channel() {
		return channel;
	}

	public AtomicBoolean completed() {
		return completed;
	}
}
