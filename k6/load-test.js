/**
 * Gradual ramp load test for the Notification Reliability System.
 * Arrival rate increases linearly from **10 req/s** to **180 req/s** over **RAMP_DURATION** (default 10m), then stops.
 *
 * Run (from repo root, stack up, NGINX on localhost:80):
 *   k6 run k6/load-test.js
 *
 * Override base URL or ramp length:
 *   k6 run -e BASE_URL=http://localhost:80 -e RAMP_DURATION=15m k6/load-test.js
 */
import http from "k6/http";
import { check } from "k6";
import { Counter, Rate } from "k6/metrics";

const START_RATE_PER_SEC = 10;
const TARGET_RATE_PER_SEC = 180;
/** Wall-clock length of the linear ramp (10 → 180 req/s). */
const RAMP_DURATION = __ENV.RAMP_DURATION || "10m";

const errorRate = new Rate("errors");
const accepted = new Counter("accepted_202");

function randomUuid() {
	return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
		const r = (Math.random() * 16) | 0;
		const v = c === "x" ? r : (r & 0x3) | 0x8;
		return v.toString(16);
	});
}

const BASE_URL = __ENV.BASE_URL || "http://localhost:80";
const NOTIFY_URL = `${BASE_URL.replace(/\/$/, "")}/api/notifications`;

export const options = {
	discardResponseBodies: true,
	scenarios: {
		gradual_ramp: {
			executor: "ramping-arrival-rate",
			startRate: START_RATE_PER_SEC,
			timeUnit: "1s",
			stages: [{ duration: RAMP_DURATION, target: TARGET_RATE_PER_SEC }],
			// If API is slow, k6 needs enough VUs to sustain the target rate; raise maxVUs if you see "Insufficient VUs".
			preAllocatedVUs: 200,
			maxVUs: 3000,
			gracefulStop: "30s",
		},
	},
	thresholds: {
		http_req_failed: ["rate<0.15"],
		http_req_duration: ["p(95)<5000", "p(99)<10000"],
		errors: ["rate<0.15"],
	},
};

export default function () {
	const isEmail = Math.random() < 0.7;
	const body = JSON.stringify({
		channel: isEmail ? "EMAIL" : "SMS",
		recipient: isEmail ? `load-${randomUuid()}@example.com` : `+1555${String(Math.floor(Math.random() * 1e7)).padStart(7, "0")}`,
		body: `k6 stress ${randomUuid()}`,
		notificationId: randomUuid(),
	});

	const res = http.post(NOTIFY_URL, body, {
		headers: { "Content-Type": "application/json" },
		tags: { name: "enqueue" },
	});

	const ok = check(res, {
		"status is 202": (r) => r.status === 202,
	});

	errorRate.add(!ok);
	if (res.status === 202) {
		accepted.add(1);
	}
}

export function handleSummary(data) {
	return {
		stdout: textSummary(data),
	};
}

function textSummary(data) {
	const http = data.metrics.http_req_duration;
	const httpVals = http && http.values ? http.values : {};
	const reqs = data.metrics.http_reqs;
	const failed = data.metrics.http_req_failed;
	const p95 = httpVals["p(95)"];
	const p99 = httpVals["p(99)"];
	const lines = [
		"",
		"=== k6 summary (Notification Reliability) ===",
		`  ramp: ${START_RATE_PER_SEC} → ${TARGET_RATE_PER_SEC} msg/s over ${RAMP_DURATION}`,
		`  http_reqs: ${reqs && reqs.values ? reqs.values.count : "n/a"}`,
		`  http_req_failed rate: ${failed && failed.values ? failed.values.rate.toFixed(4) : "n/a"}`,
		`  http_req_duration p(95): ${p95 !== undefined ? p95.toFixed(1) : "n/a"} ms`,
		`  http_req_duration p(99): ${p99 !== undefined ? p99.toFixed(1) : "n/a"} ms`,
		"",
	];
	return lines.join("\n");
}
