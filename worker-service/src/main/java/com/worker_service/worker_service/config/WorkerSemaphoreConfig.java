package com.worker_service.worker_service.config;

import java.util.concurrent.Semaphore;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class WorkerSemaphoreConfig {

	@Bean
	Semaphore workerDeliverySemaphore(NotificationProperties properties) {
		return new Semaphore(properties.getWorker().getMaxInFlight(), true);
	}
}
