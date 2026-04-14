package com.notifications.mockdelivery;

import java.security.SecureRandom;
import java.util.Map;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class DeliveryController {

	private static final SecureRandom RANDOM = new SecureRandom();

	@Value("${mock.failure-rate:0.12}")
	private double failureRate;

	@PostMapping("/email/send")
	public ResponseEntity<Map<String, Object>> email(@RequestBody Map<String, Object> body) throws InterruptedException {
		return respond(body);
	}

	@PostMapping("/sms/send")
	public ResponseEntity<Map<String, Object>> sms(@RequestBody Map<String, Object> body) throws InterruptedException {
		return respond(body);
	}

	private ResponseEntity<Map<String, Object>> respond(Map<String, Object> body) throws InterruptedException {
		Thread.sleep(100 + RANDOM.nextInt(701));
		UUID.fromString(String.valueOf(body.get("notificationId")));

		if (RANDOM.nextDouble() < clamp(failureRate, 0.05, 0.20)) {
			boolean permanent = RANDOM.nextDouble() < 0.25;
			if (permanent) {
				return ResponseEntity.ok(Map.of("success", false, "code", "PERM"));
			}
			return ResponseEntity.ok(Map.of("success", false, "code", "TEMP"));
		}
		return ResponseEntity.ok(Map.of("success", true));
	}

	private static double clamp(double v, double min, double max) {
		return Math.max(min, Math.min(max, v));
	}
}
