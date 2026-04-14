/**
 * Gradual ramp load test for the Notification Reliability System.
 *
 * Run (from repo root, with stack up and NGINX on localhost:80):
 *   k6 run k6/load-test.js
 *
 * Override base URL:
 *   k6 run -e BASE_URL=http://localhost:80 k6/load-test.js
 */
import http from "k6/http";
import { check } from "k6";
import { Counter, Rate } from "k6/metrics";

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
	scenarios: {
		gradual_ramp: {
			executor: "ramping-arrival-rate",
			startRate: 0,
			timeUnit: "1s",
			preAllocatedVUs: 2000,
			maxVUs: 20000,
			stages: [
				{ duration: "60s", target: 100 },
				{ duration: "60s", target: 100 },
				{ duration: "90s", target: 500 },
				{ duration: "90s", target: 500 },
				{ duration: "90s", target: 1000 },
				{ duration: "90s", target: 1000 },
				{ duration: "90s", target: 2000 },
				{ duration: "90s", target: 2000 },
				{ duration: "120s", target: 5000 },
				{ duration: "120s", target: 5000 },
			],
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
		`  http_reqs: ${reqs && reqs.values ? reqs.values.count : "n/a"}`,
		`  http_req_failed rate: ${failed && failed.values ? failed.values.rate.toFixed(4) : "n/a"}`,
		`  http_req_duration p(95): ${p95 !== undefined ? p95.toFixed(1) : "n/a"} ms`,
		`  http_req_duration p(99): ${p99 !== undefined ? p99.toFixed(1) : "n/a"} ms`,
		"",
	];
	return lines.join("\n");
}
