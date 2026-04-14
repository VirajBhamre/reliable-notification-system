package com.api_service.api_service.config;

import java.util.List;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Contact;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.servers.Server;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfiguration {

	@Value("${openapi.server-url:}")
	private String configuredServerUrl;

	@Bean
	OpenAPI notificationOpenApi() {
		Server server = new Server()
				.url(configuredServerUrl.isBlank() ? "/" : configuredServerUrl)
				.description(configuredServerUrl.isBlank()
						? "Same origin as this page (through NGINX), e.g. http://localhost:80"
						: "Explicit server URL");
		return new OpenAPI()
				.servers(List.of(server))
				.info(new Info()
						.title("Notification API")
						.version("1.0")
						.description("""
								Accepts email/SMS notification requests, publishes to RabbitMQ, returns immediately (no DB on the hot path). \
								With default Docker Compose port mappings, open **Swagger UI** at http://localhost:80/swagger-ui.html \
								and **OpenAPI JSON** at http://localhost:80/v3/api-docs (both go through NGINX on host port **80**).
								""")
						.contact(new Contact().name("notification-system")));
	}
}
