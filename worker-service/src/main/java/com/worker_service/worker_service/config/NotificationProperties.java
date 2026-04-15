package com.worker_service.worker_service.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "notification")
public class NotificationProperties {

	private final Worker worker = new Worker();
	private final Delivery delivery = new Delivery();
	private final Retry retry = new Retry();

	public Worker getWorker() {
		return worker;
	}

	public Delivery getDelivery() {
		return delivery;
	}

	public Retry getRetry() {
		return retry;
	}

	public static class Worker {
		private String channel = "EMAIL";
		private String queue = "email.main";
		private int maxInFlight = 120;

		public String getChannel() {
			return channel;
		}

		public void setChannel(String channel) {
			this.channel = channel;
		}

		public String getQueue() {
			return queue;
		}

		public void setQueue(String queue) {
			this.queue = queue;
		}

		public int getMaxInFlight() {
			return maxInFlight;
		}

		public void setMaxInFlight(int maxInFlight) {
			this.maxInFlight = maxInFlight;
		}
	}

	public static class Delivery {
		private String emailBaseUrl = "http://localhost:8101";
		private String smsBaseUrl = "http://localhost:8102";

		public String getEmailBaseUrl() {
			return emailBaseUrl;
		}

		public void setEmailBaseUrl(String emailBaseUrl) {
			this.emailBaseUrl = emailBaseUrl;
		}

		public String getSmsBaseUrl() {
			return smsBaseUrl;
		}

		public void setSmsBaseUrl(String smsBaseUrl) {
			this.smsBaseUrl = smsBaseUrl;
		}
	}

	public static class Retry {
		private int maxAttempts = 5;

		public int getMaxAttempts() {
			return maxAttempts;
		}

		public void setMaxAttempts(int maxAttempts) {
			this.maxAttempts = maxAttempts;
		}
	}
}
