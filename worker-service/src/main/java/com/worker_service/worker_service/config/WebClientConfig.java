package com.worker_service.worker_service.config;

import java.time.Duration;

import io.netty.channel.ChannelOption;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.reactive.function.client.WebClient;

import reactor.netty.http.client.HttpClient;

@Configuration
public class WebClientConfig {

	@Bean
	WebClient deliveryWebClient() {
		HttpClient httpClient = HttpClient.create()
			.responseTimeout(Duration.ofSeconds(4))
			.option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 2_000);
		return WebClient.builder()
			.clientConnector(new ReactorClientHttpConnector(httpClient))
			.build();
	}
}
