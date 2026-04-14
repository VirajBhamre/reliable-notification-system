package com.worker_service.worker_service.config;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class ProcessingConfig {

	@Bean(destroyMethod = "shutdown")
	ExecutorService notificationWorkerExecutor(MeterRegistry registry) {
		ThreadPoolExecutor executor = (ThreadPoolExecutor) Executors.newFixedThreadPool(40);
		ExecutorServiceMetrics.monitor(registry, executor, "notification.worker");
		return executor;
	}
}
