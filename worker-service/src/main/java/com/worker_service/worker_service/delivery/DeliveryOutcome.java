package com.worker_service.worker_service.delivery;

public sealed interface DeliveryOutcome permits DeliveryOutcome.Success, DeliveryOutcome.TemporaryFailure,
		DeliveryOutcome.PermanentFailure {

	record Success() implements DeliveryOutcome {
	}

	record TemporaryFailure(String reason) implements DeliveryOutcome {
	}

	record PermanentFailure(String reason) implements DeliveryOutcome {
	}
}
