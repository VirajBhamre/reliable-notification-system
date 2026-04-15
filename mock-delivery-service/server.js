"use strict";

const express = require("express");

const PORT = Number(process.env.SERVER_PORT || 8080);
const seenOk = new Set();

const app = express();
app.use(express.json({ limit: "512kb" }));

function delayMs(min, max) {
  return min + Math.floor(Math.random() * (max - min + 1));
}

function randomFailure() {
  const p = 0.05 + Math.random() * 0.05;
  return Math.random() < p;
}

function handleSend(req, res, minMs, maxMs) {
  const messageId = req.body && req.body.messageId;
  if (!messageId || typeof messageId !== "string") {
    res.status(400).json({ success: false, code: "INVALID" });
    return;
  }
  if (seenOk.has(messageId)) {
    console.log("duplicate");
    res.json({ success: true });
    return;
  }
  const ms = delayMs(minMs, maxMs);
  setTimeout(() => {
    if (randomFailure()) {
      const perm = Math.random() < 0.25;
      res.json({ success: false, code: perm ? "PERM" : "TEMP" });
      return;
    }
    seenOk.add(messageId);
    res.json({ success: true });
  }, ms);
}

app.get("/actuator/health", (_req, res) => {
  res.json({ status: "UP" });
});

app.post("/send-email", (req, res) => {
  handleSend(req, res, 50, 120);
});

app.post("/send-sms", (req, res) => {
  handleSend(req, res, 100, 250);
});

app.listen(PORT, "0.0.0.0", () => {});
