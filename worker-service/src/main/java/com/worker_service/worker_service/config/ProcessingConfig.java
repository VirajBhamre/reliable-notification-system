package com.worker_service.worker_service.config;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class ProcessingConfig {

	@Bean(destroyMethod = "shutdown")
	ExecutorService notificationWorkerExecutor() {
		return Executors.newFixedThreadPool(40);
	}
}
