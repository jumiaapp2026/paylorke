const express = require("express");
const path = require("path");
const crypto = require("crypto");

const app = express();
const PORT = process.env.PORT || 3000;
const RATE_LIMIT_MS = 3000; // 1 request every 3 seconds

app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

// Helper for timestamped Render logs
function logInfo(msg, meta = "") {
  const ts = new Date().toISOString();
  console.log(`[${ts}] [INFO] ${msg}`, meta ? JSON.stringify(meta) : "");
}

function logError(msg, err = "") {
  const ts = new Date().toISOString();
  console.error(`[${ts}] [ERROR] ${msg}`, err ? JSON.stringify(err) : "");
}

// Normalize Kenyan phone numbers to 2547XXXXXXXX or 2541XXXXXXXX
function normalizePhone(raw) {
  const digits = String(raw).replace(/\D/g, "");
  if (digits.startsWith("0") && digits.length === 10) {
    return "254" + digits.slice(1);
  }
  if (digits.startsWith("254") && digits.length === 12) {
    return digits;
  }
  if ((digits.startsWith("7") || digits.startsWith("1")) && digits.length === 9) {
    return "254" + digits;
  }
  return null;
}

// In-memory queue & live status log for the UI
const queue = [];
const recentLogs = [];
let isProcessing = false;
let lastRequestTime = 0;

function pushUiLog(entry) {
  recentLogs.unshift({
    id: crypto.randomUUID(),
    time: new Date().toLocaleTimeString("en-KE", { timeZone: "Africa/Nairobi" }),
    ...entry,
  });
  if (recentLogs.length > 100) recentLogs.pop();
}

async function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function processQueue() {
  if (isProcessing) return;
  isProcessing = true;

  logInfo("Queue processor started", { pending: queue.length });

  while (queue.length > 0) {
    const now = Date.now();
    const waitMs = Math.max(0, RATE_LIMIT_MS - (now - lastRequestTime));
    if (waitMs > 0) {
      logInfo(`Rate limit active — waiting ${waitMs}ms before next STK push`);
      await sleep(waitMs);
    }

    const job = queue.shift();
    lastRequestTime = Date.now();

    const apiKey = process.env.PAYLOR_API_KEY;
    if (!apiKey) {
      const errMsg = "Missing PAYLOR_API_KEY environment variable on server";
      logError(errMsg, { phone: job.phone, reference: job.reference });
      pushUiLog({ status: "error", phone: job.phone, reference: job.reference, message: errMsg });
      continue;
    }

    const payload = {
      phone: job.phone,
      amount: job.amount,
      reference: job.reference,
      description: job.description || "Payment request",
    };

    if (job.channelId) payload.channelId = job.channelId;
    if (job.callbackUrl) payload.callbackUrl = job.callbackUrl;

    logInfo(`Sending STK push -> ${job.phone}`, { reference: job.reference, amount: job.amount });

    try {
      const res = await fetch(
        "https://api.paylorke.com/api/v1/merchants/payments/stk-push",
        {
          method: "POST",
          headers: {
            Authorization: `Bearer ${apiKey}`,
            "Content-Type": "application/json",
            "Idempotency-Key": job.idempotencyKey,
          },
          body: JSON.stringify(payload),
        }
      );

      const data = await res.json().catch(() => ({ raw: "Non-JSON response" }));

      if (!res.ok) {
        logError(`STK Push FAILED for ${job.phone} (HTTP ${res.status})`, data);
        pushUiLog({
          status: "error",
          phone: job.phone,
          reference: job.reference,
          message: `HTTP ${res.status}: ${data.message || JSON.stringify(data)}`,
        });
      } else {
        logInfo(`STK Push SENT to ${job.phone} (HTTP ${res.status})`, data);
        pushUiLog({
          status: "success",
          phone: job.phone,
          reference: job.reference,
          message: `Sent (HTTP ${res.status}) — Remaining in queue: ${queue.length}`,
        });
      }
    } catch (err) {
      logError(`Network error sending STK push to ${job.phone}`, { error: err.message });
      pushUiLog({
        status: "error",
        phone: job.phone,
        reference: job.reference,
        message: `Network error: ${err.message}`,
      });
    }
  }

  isProcessing = false;
  logInfo("Queue empty — processor idle");
}

// API: Enqueue phone numbers
app.post("/api/send", (req, res) => {
  const { phones, amount, referencePrefix, channelId, description, callbackUrl } = req.body;

  if (!Array.isArray(phones) || phones.length === 0) {
    return res.status(400).json({ error: "Provide at least one phone number." });
  }

  const parsedAmount = Number(amount);
  if (!Number.isFinite(parsedAmount) || parsedAmount <= 0) {
    return res.status(400).json({ error: "Amount must be a positive number." });
  }

  const accepted = [];
  const rejected = [];

  for (const raw of phones) {
    const normalized = normalizePhone(raw);
    if (!normalized) {
      rejected.push(raw);
      logError(`Invalid phone number skipped: "${raw}"`);
      pushUiLog({ status: "error", phone: raw, reference: "-", message: "Invalid Kenyan phone format" });
      continue;
    }

    const ref = `${(referencePrefix || "ORD").trim()}-${Date.now().toString().slice(-6)}-${Math.floor(Math.random() * 1000)}`;
    const job = {
      phone: normalized,
      amount: parsedAmount,
      reference: ref,
      channelId: (channelId || process.env.PAYLOR_CHANNEL_ID || "").trim() || undefined,
      description: (description || "Checkout payment").trim(),
      callbackUrl: (callbackUrl || "").trim() || undefined,
      idempotencyKey: crypto.randomUUID(),
    };

    queue.push(job);
    accepted.push(normalized);
  }

  logInfo(`Batch queued`, { accepted: accepted.length, rejected: rejected.length, totalQueue: queue.length });

  // Kick off background worker (1 req / 3 sec)
  processQueue();

  res.json({
    queued: accepted.length,
    rejected,
    pendingInQueue: queue.length,
  });
});

// API: Status polling for the web UI
app.get("/api/status", (req, res) => {
  res.json({
    isProcessing,
    pendingInQueue: queue.length,
    logs: recentLogs,
  });
});

// Webhook endpoint for Paylor callbacks
app.post("/api/paylor-callback", (req, res) => {
  logInfo("Received Paylor webhook callback", req.body);
  res.status(200).json({ received: true });
});

app.listen(PORT, () => {
  logInfo(`Paylor STK Push Bot running on port ${PORT} (Rate limit: 1 req / ${RATE_LIMIT_MS / 1000}s)`);
});
