package com.api_service.api_service.api;

import tools.jackson.databind.json.JsonMapper;
import tools.jackson.core.JacksonException;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

import com.api_service.api_service.messaging.RabbitNames;

@Service
public class NotificationPublisher {

	private final RabbitTemplate rabbitTemplate;
	private final JsonMapper jsonMapper;

	public NotificationPublisher(RabbitTemplate rabbitTemplate, JsonMapper jsonMapper) {
		this.rabbitTemplate = rabbitTemplate;
		this.jsonMapper = jsonMapper;
	}

	public void publish(NotificationEnvelope envelope) {
		String routingKey = switch (envelope.channel()) {
			case EMAIL -> RabbitNames.ROUTING_EMAIL;
			case SMS -> RabbitNames.ROUTING_SMS;
		};
		try {
			byte[] body = jsonMapper.writeValueAsBytes(envelope);
			MessageProperties props = new MessageProperties();
			props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
			rabbitTemplate.send(RabbitNames.EXCHANGE, routingKey, new Message(body, props));
		}
		catch (JacksonException ex) {
			throw new IllegalStateException(ex);
		}
	}
}
