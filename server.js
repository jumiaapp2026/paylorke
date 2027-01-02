const express = require("express");
const path = require("path");
const fs = require("fs");
const crypto = require("crypto");
const { DatabaseSync } = require("node:sqlite"); // Requires Node 22+ / 24+

const app = express();
const PORT = process.env.PORT || 3000;
const RATE_LIMIT_WINDOW_MS = 60_000;
const RATE_LIMIT_MAX_REQUESTS = 75;
const RATE_LIMIT_MS = Math.ceil(RATE_LIMIT_WINDOW_MS / RATE_LIMIT_MAX_REQUESTS); // 75 req/min (~800ms spacing)
const MAX_BATCH_SIZE = 10000;

const DB_PATH = process.env.SQLITE_PATH || path.join(__dirname, "data", "paylor.sqlite");
fs.mkdirSync(path.dirname(DB_PATH), { recursive: true });

const db = new DatabaseSync(DB_PATH);
db.exec(`
  PRAGMA journal_mode = WAL;
  PRAGMA synchronous = NORMAL;
  PRAGMA busy_timeout = 5000;

  CREATE TABLE IF NOT EXISTS stk_jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    phone TEXT NOT NULL,
    amount REAL NOT NULL,
    reference TEXT NOT NULL UNIQUE,
    channel_id TEXT,
    description TEXT NOT NULL,
    callback_url TEXT,
    idempotency_key TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL DEFAULT 'queued', -- queued | processing | sent | failed
    http_status INTEGER,
    response_json TEXT,
    error_message TEXT,
    callback_status TEXT,
    callback_payload TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    sent_at TEXT,
    callback_received_at TEXT
  );

  CREATE INDEX IF NOT EXISTS idx_stk_jobs_status_id ON stk_jobs (status, id);

  CREATE TABLE IF NOT EXISTS webhook_callbacks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    reference TEXT,
    status TEXT,
    payload_json TEXT NOT NULL,
    received_at TEXT NOT NULL DEFAULT (datetime('now'))
  );
`);

// Recover any jobs interrupted mid-flight before a restart
const recovered = db.prepare(`
  UPDATE stk_jobs
  SET status = 'queued'
  WHERE status = 'processing'
`).run();

const stmtInsertJob = db.prepare(`
  INSERT INTO stk_jobs (
    phone, amount, reference, channel_id, description, callback_url, idempotency_key, status
  ) VALUES (?, ?, ?, ?, ?, ?, ?, 'queued')
`);

const stmtClaimNextJob = db.prepare(`
  SELECT * FROM stk_jobs
  WHERE status = 'queued'
  ORDER BY id ASC
  LIMIT 1
`);

const stmtMarkProcessing = db.prepare(`
  UPDATE stk_jobs SET status = 'processing' WHERE id = ?
`);

const stmtMarkSent = db.prepare(`
  UPDATE stk_jobs
  SET status = 'sent', http_status = ?, response_json = ?, error_message = NULL, sent_at = datetime('now')
  WHERE id = ?
`);

const stmtMarkFailed = db.prepare(`
  UPDATE stk_jobs
  SET status = 'failed', http_status = ?, response_json = ?, error_message = ?, sent_at = datetime('now')
  WHERE id = ?
`);

const stmtPendingCount = db.prepare(`
  SELECT COUNT(*) AS count FROM stk_jobs WHERE status IN ('queued', 'processing')
`);

const stmtStats = db.prepare(`
  SELECT
    SUM(CASE WHEN status = 'queued' THEN 1 ELSE 0 END) AS queued,
    SUM(CASE WHEN status = 'processing' THEN 1 ELSE 0 END) AS processing,
    SUM(CASE WHEN status = 'sent' THEN 1 ELSE 0 END) AS sent,
    SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed,
    SUM(CASE WHEN callback_status IS NOT NULL THEN 1 ELSE 0 END) AS callbacks_matched
  FROM stk_jobs
`);

const stmtRecentJobs = db.prepare(`
  SELECT
    id, phone, amount, reference, status, http_status, error_message,
    callback_status, created_at, sent_at, callback_received_at
  FROM stk_jobs
  ORDER BY id DESC
  LIMIT 200
`);

const stmtInsertCallback = db.prepare(`
  INSERT INTO webhook_callbacks (reference, status, payload_json)
  VALUES (?, ?, ?)
`);

const stmtMatchCallbackByRef = db.prepare(`
  UPDATE stk_jobs
  SET callback_status = ?, callback_payload = ?, callback_received_at = datetime('now')
  WHERE reference = ?
`);

app.use(express.json({ limit: "2mb" }));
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

function getPendingCount() {
  return Number(stmtPendingCount.get().count || 0);
}

async function processQueue() {
  if (isProcessing) return;
  isProcessing = true;

  logInfo("Queue processor started", {
    pending: getPendingCount(),
    rateLimitPerMinute: RATE_LIMIT_MAX_REQUESTS,
    minSpacingMs: RATE_LIMIT_MS,
    dbPath: DB_PATH,
  });

  try {
    while (true) {
      const job = stmtClaimNextJob.get();
      if (!job) break;

      const elapsed = Date.now() - lastDispatchTime;
      const waitMs = Math.max(0, RATE_LIMIT_MS - elapsed);
      if (waitMs > 0) {
        logInfo(`Rate limit active — waiting ${waitMs}ms before next STK push`);
        await sleep(waitMs);
      }

      stmtMarkProcessing.run(job.id);

      const apiKey = process.env.PAYLOR_API_KEY;
      if (!apiKey) {
        const errMsg = "Missing PAYLOR_API_KEY environment variable on server";
        stmtMarkFailed.run(null, null, errMsg, job.id);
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
      if (job.channel_id) payload.channelId = job.channel_id;
      if (job.callback_url) payload.callbackUrl = job.callback_url;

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
              "Idempotency-Key": job.idempotency_key,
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

        const serialized = JSON.stringify(data).slice(0, 4000);
        const remaining = Math.max(0, getPendingCount() - 1);

        if (!res.ok) {
          const errMsg = `HTTP ${res.status}: ${data.message || serialized}`;
          stmtMarkFailed.run(res.status, serialized, errMsg, job.id);
          logError(`STK Push FAILED for ${job.phone} (HTTP ${res.status})`, data);
          pushUiLog({
            status: "error",
            phone: job.phone,
            reference: job.reference,
            message: errMsg,
          });
        } else {
          stmtMarkSent.run(res.status, serialized, job.id);
          logInfo(`STK Push SENT to ${job.phone} (HTTP ${res.status})`, data);
          pushUiLog({
            status: "success",
            phone: job.phone,
            reference: job.reference,
            message: `Sent (HTTP ${res.status}) — Remaining: ${remaining}`,
          });
        }
      } catch (err) {
        const errMsg = `Network error: ${err.message}`;
        stmtMarkFailed.run(null, null, errMsg, job.id);
        logError(`Network error sending STK push to ${job.phone}`, err);
        pushUiLog({
          status: "error",
          phone: job.phone,
          reference: job.reference,
          message: errMsg,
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

function insertBatch(jobs) {
  db.exec("BEGIN IMMEDIATE");
  try {
    for (const j of jobs) {
      stmtInsertJob.run(
        j.phone,
        j.amount,
        j.reference,
        j.channelId || null,
        j.description,
        j.callbackUrl || null,
        j.idempotencyKey
      );
    }
    db.exec("COMMIT");
  } catch (err) {
    db.exec("ROLLBACK");
    throw err;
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

  const prefix =
    String(referencePrefix || "ORD")
      .trim()
      .replace(/[^A-Za-z0-9_-]/g, "")
      .slice(0, 12) || "ORD";

  const accepted = [];
  const rejected = [];
  const jobsToInsert = [];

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

    jobsToInsert.push({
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

  try {
    insertBatch(jobsToInsert);
  } catch (err) {
    logError("Failed to persist batch to SQLite", err);
    return res.status(500).json({ error: "Failed to persist batch to SQLite." });
  }

  const pendingInQueue = getPendingCount();
  logInfo("Batch queued in SQLite", {
    accepted: accepted.length,
    rejected: rejected.length,
    pendingInQueue,
  });

  processQueue().catch((err) => logError("Unhandled queue processor failure", err));

  res.json({
    queued: accepted.length,
    rejected,
    pendingInQueue,
  });
});

app.get("/api/status", (req, res) => {
  const stats = stmtStats.get() || {};
  res.json({
    isProcessing,
    pendingInQueue: getPendingCount(),
    rateLimitPerMinute: RATE_LIMIT_MAX_REQUESTS,
    stats: {
      queued: Number(stats.queued || 0),
      processing: Number(stats.processing || 0),
      sent: Number(stats.sent || 0),
      failed: Number(stats.failed || 0),
      callbacksMatched: Number(stats.callbacks_matched || 0),
    },
    jobs: stmtRecentJobs.all(),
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

  const body = req.body || {};
  const data = body.data && typeof body.data === "object" ? body.data : body;
  const reference =
    data.reference ||
    body.reference ||
    data.merchantReference ||
    data.externalReference ||
    null;
  const status =
    data.status ||
    body.status ||
    data.resultCode ||
    body.event ||
    "received";

  const payloadJson = JSON.stringify(body).slice(0, 8000);
  stmtInsertCallback.run(reference, String(status), payloadJson);

  let matchedChanges = 0;
  if (reference) {
    const info = stmtMatchCallbackByRef.run(String(status), payloadJson, String(reference));
    matchedChanges = Number(info.changes || 0);
  }

  logInfo("Received Paylor webhook callback", { reference, status, matchedChanges });
  pushUiLog({
    status: matchedChanges > 0 ? "success" : "info",
    phone: data.phone || "-",
    reference: reference || "-",
    message: `Callback: ${status}${matchedChanges ? " (matched job)" : " (unmatched)"}`,
  });

  res.status(200).json({ received: true, matched: matchedChanges > 0 });
});

if (recovered.changes > 0) {
  logInfo(`Recovered ${recovered.changes} interrupted STK jobs back to queued`);
}

app.listen(PORT, () => {
  const pending = getPendingCount();
  logInfo(
    `Paylor STK Push Bot running on port ${PORT} (Rate limit: ${RATE_LIMIT_MAX_REQUESTS} req/min, DB: ${DB_PATH}, pending: ${pending})`
  );
  if (pending > 0) {
    processQueue().catch((err) => logError("Unhandled queue processor failure", err));
  }
});
