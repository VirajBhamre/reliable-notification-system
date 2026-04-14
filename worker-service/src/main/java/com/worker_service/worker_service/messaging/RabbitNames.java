package com.worker_service.worker_service.messaging;

public final class RabbitNames {

	public static final String EXCHANGE = "notifications.direct";

	public static final String ROUTING_EMAIL = "email";
	public static final String ROUTING_SMS = "sms";

	public static final String EMAIL_MAIN = "email.main";
	public static final String EMAIL_RETRY = "email.retry";
	public static final String EMAIL_DLQ = "email.dlq";

	public static final String SMS_MAIN = "sms.main";
	public static final String SMS_RETRY = "sms.retry";
	public static final String SMS_DLQ = "sms.dlq";

	private RabbitNames() {
	}
}
