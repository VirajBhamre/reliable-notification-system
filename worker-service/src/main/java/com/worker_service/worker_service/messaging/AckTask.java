package com.worker_service.worker_service.messaging;

import com.rabbitmq.client.AMQP;

public record AckTask(long deliveryTag, AckAction action, AMQP.BasicProperties republishProps, byte[] republishBody,
		String republishQueue) {

	public static AckTask ackOnly(long deliveryTag) {
		return new AckTask(deliveryTag, AckAction.ACK_ONLY, null, null, null);
	}

	public static AckTask republishThenAck(long deliveryTag, String queue, AMQP.BasicProperties props, byte[] body) {
		return new AckTask(deliveryTag, AckAction.REPUBLISH_THEN_ACK, props, body, queue);
	}

	public enum AckAction {
		ACK_ONLY,
		REPUBLISH_THEN_ACK
	}
}
