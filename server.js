const express = require("express");
const path = require("path");
const crypto = require("crypto");

const app = express();
const PORT = process.env.PORT || 3000;
const RATE_LIMIT_WINDOW_MS = 60_000;
const RATE_LIMIT_MAX_REQUESTS = 75;
const RATE_LIMIT_MS = Math.ceil(RATE_LIMIT_WINDOW_MS / RATE_LIMIT_MAX_REQUESTS); // 75 req/min (~800ms spacing)
const MAX_BATCH_SIZE = 500;

app.use(express.json({ limit: "256kb" }));
app.use(express.static(path.join(__dirname, "public")));

function logInfo(msg, meta = null) {
  const ts = new Date().toISOString();
  console.log(`[${ts}] [INFO] ${msg}`, meta ? JSON.stringify(meta) : "");
}

function logError(msg, err = null) {
  const ts = new Date().toISOString();
  const normalized =
    err instanceof Error
      ? { message: err.message, stack: err.stack }
      : err;
  console.error(`[${ts}] [ERROR] ${msg}`, normalized ? JSON.stringify(normalized) : "");
}

function normalizePhone(raw) {
  const digits = String(raw ?? "").replace(/\D/g, "");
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

function sanitizeCallbackUrl(rawUrl) {
  if (!rawUrl) return undefined;
  try {
    const parsed = new URL(String(rawUrl).trim());
    if (parsed.protocol === "https:") return parsed.toString();
  } catch {
    return undefined;
  }
  return undefined;
}

const queue = [];
const recentLogs = [];
let isProcessing = false;
let lastDispatchTime = 0;

function pushUiLog(entry) {
  recentLogs.unshift({
    id: crypto.randomUUID(),
    time: new Date().toLocaleTimeString("en-KE", { timeZone: "Africa/Nairobi" }),
    ...entry,
  });
  if (recentLogs.length > 200) recentLogs.pop();
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function processQueue() {
  if (isProcessing) return;
  isProcessing = true;

  logInfo("Queue processor started", {
    pending: queue.length,
    rateLimitPerMinute: RATE_LIMIT_MAX_REQUESTS,
    minSpacingMs: RATE_LIMIT_MS,
  });

  try {
    while (queue.length > 0) {
      const elapsed = Date.now() - lastDispatchTime;
      const waitMs = Math.max(0, RATE_LIMIT_MS - elapsed);
      if (waitMs > 0) {
        logInfo(`Rate limit active — waiting ${waitMs}ms before next STK push`);
        await sleep(waitMs);
      }

      const job = queue.shift();
      const apiKey = process.env.PAYLOR_API_KEY;

      if (!apiKey) {
        const errMsg = "Missing PAYLOR_API_KEY environment variable on server";
        logError(errMsg, { phone: job.phone, reference: job.reference });
        pushUiLog({ status: "error", phone: job.phone, reference: job.reference, message: errMsg });
        lastDispatchTime = Date.now();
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

      logInfo(`Sending STK push -> ${job.phone}`, {
        reference: job.reference,
        amount: job.amount,
      });

      const controller = new AbortController();
      const timeout = setTimeout(() => controller.abort(), 15000);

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
            signal: controller.signal,
          }
        );

        const rawText = await res.text();
        let data;
        try {
          data = JSON.parse(rawText);
        } catch {
          data = { raw: rawText.slice(0, 300) };
        }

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
            message: `Sent (HTTP ${res.status}) — Remaining: ${queue.length}`,
          });
        }
      } catch (err) {
        logError(`Network error sending STK push to ${job.phone}`, err);
        pushUiLog({
          status: "error",
          phone: job.phone,
          reference: job.reference,
          message: `Network error: ${err.message}`,
        });
      } finally {
        clearTimeout(timeout);
        lastDispatchTime = Date.now();
      }
    }
  } finally {
    isProcessing = false;
    logInfo("Queue empty — processor idle");
  }
}

app.post("/api/send", (req, res) => {
  const { phones, amount, referencePrefix, channelId, description, callbackUrl } = req.body || {};

  if (!Array.isArray(phones) || phones.length === 0) {
    return res.status(400).json({ error: "Provide at least one phone number." });
  }
  if (phones.length > MAX_BATCH_SIZE) {
    return res.status(400).json({ error: `Batch exceeds max of ${MAX_BATCH_SIZE} numbers.` });
  }

  const parsedAmount = Number(amount);
  if (!Number.isFinite(parsedAmount) || parsedAmount <= 0) {
    return res.status(400).json({ error: "Amount must be a positive number." });
  }

  const validCallback = sanitizeCallbackUrl(callbackUrl);
  if (callbackUrl && !validCallback) {
    return res.status(400).json({ error: "callbackUrl must be a valid https:// URL." });
  }

  const prefix = String(referencePrefix || "ORD")
    .trim()
    .replace(/[^A-Za-z0-9_-]/g, "")
    .slice(0, 12) || "ORD";

  const accepted = [];
  const rejected = [];

  for (const raw of phones) {
    const normalized = normalizePhone(raw);
    if (!normalized) {
      rejected.push(raw);
      logError(`Invalid phone number skipped: "${raw}"`);
      pushUiLog({
        status: "error",
        phone: String(raw),
        reference: "-",
        message: "Invalid Kenyan phone format",
      });
      continue;
    }

    const suffix = crypto.randomBytes(3).toString("hex");
    const ref = `${prefix}-${Date.now().toString().slice(-6)}-${suffix}`;

    queue.push({
      phone: normalized,
      amount: parsedAmount,
      reference: ref,
      channelId: String(channelId || process.env.PAYLOR_CHANNEL_ID || "").trim() || undefined,
      description: String(description || "Checkout payment").trim().slice(0, 120),
      callbackUrl: validCallback,
      idempotencyKey: crypto.randomUUID(),
    });
    accepted.push(normalized);
  }

  logInfo("Batch queued", {
    accepted: accepted.length,
    rejected: rejected.length,
    totalQueue: queue.length,
  });

  processQueue().catch((err) => logError("Unhandled queue processor failure", err));

  res.json({
    queued: accepted.length,
    rejected,
    pendingInQueue: queue.length,
  });
});

app.get("/api/status", (req, res) => {
  res.json({
    isProcessing,
    pendingInQueue: queue.length,
    rateLimitPerMinute: RATE_LIMIT_MAX_REQUESTS,
    logs: recentLogs,
  });
});

app.post("/api/paylor-callback", (req, res) => {
  const expectedToken = process.env.PAYLOR_WEBHOOK_SECRET;
  if (expectedToken) {
    const provided = req.get("x-webhook-secret") || req.query.token;
    if (provided !== expectedToken) {
      logError("Unauthorized Paylor webhook attempt");
      return res.status(401).json({ error: "Unauthorized" });
    }
  }

  logInfo("Received Paylor webhook callback", req.body);
  res.status(200).json({ received: true });
});

app.listen(PORT, () => {
  logInfo(
    `Paylor STK Push Bot running on port ${PORT} (Rate limit: ${RATE_LIMIT_MAX_REQUESTS} req/min, ~${RATE_LIMIT_MS}ms spacing)`
  );
});
