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
const MAX_ATTEMPTS = 3;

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
    idempotency_key TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL DEFAULT 'queued', -- queued | processing | sent | failed
    attempts INTEGER NOT NULL DEFAULT 0,
    next_run_at INTEGER NOT NULL DEFAULT 0,
    http_status INTEGER,
    response_json TEXT,
    error_message TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    sent_at TEXT
  );

  CREATE INDEX IF NOT EXISTS idx_stk_jobs_status_run_id ON stk_jobs (status, next_run_at, id);
`);

// Recover any jobs interrupted mid-flight before a restart
const recovered = db.prepare(`
  UPDATE stk_jobs
  SET status = 'queued', next_run_at = 0
  WHERE status = 'processing'
`).run();

const stmtInsertJob = db.prepare(`
  INSERT INTO stk_jobs (
    phone, amount, reference, channel_id, description, idempotency_key, status, next_run_at
  ) VALUES (?, ?, ?, ?, ?, ?, 'queued', 0)
`);

const stmtClaimNextJob = db.prepare(`
  SELECT * FROM stk_jobs
  WHERE status = 'queued'
  ORDER BY next_run_at ASC, id ASC
  LIMIT 1
`);

const stmtMarkProcessing = db.prepare(`
  UPDATE stk_jobs
  SET status = 'processing', attempts = attempts + 1
  WHERE id = ?
`);

const stmtMarkSent = db.prepare(`
  UPDATE stk_jobs
  SET status = 'sent', http_status = ?, response_json = ?, error_message = NULL, sent_at = datetime('now')
  WHERE id = ?
`);

const stmtRequeueWithBackoff = db.prepare(`
  UPDATE stk_jobs
  SET status = 'queued', next_run_at = ?, http_status = ?, response_json = ?, error_message = ?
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
    SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed
  FROM stk_jobs
`);

const stmtRecentJobs = db.prepare(`
  SELECT
    id, phone, amount, reference, status, attempts, http_status, error_message,
    created_at, sent_at
  FROM stk_jobs
  ORDER BY id DESC
  LIMIT 200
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
  if ((digits.startsWith("7") || digits.length === 9 && digits.startsWith("1"))) {
    return "254" + digits;
  }
  return null;
}

function parseRetryAfterMs(headerVal) {
  if (!headerVal) return 5000;
  const seconds = Number(headerVal);
  if (Number.isFinite(seconds) && seconds > 0) {
    return Math.min(Math.ceil(seconds * 1000), 60_000);
  }
  const dateMs = Date.parse(headerVal);
  if (!Number.isNaN(dateMs)) {
    return Math.min(Math.max(dateMs - Date.now(), 1000), 60_000);
  }
  return 5000;
}

const recentLogs = [];
let isProcessing = false;
let lastDispatchTime = 0;
let pauseUntil = 0;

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
      const nowBeforeClaim = Date.now();
      if (pauseUntil > nowBeforeClaim) {
        const pauseMs = pauseUntil - nowBeforeClaim;
        logInfo(`Backoff active — pausing queue for ${pauseMs}ms`);
        await sleep(pauseMs);
      }

      const job = stmtClaimNextJob.get();
      if (!job) break;

      if (job.next_run_at > Date.now()) {
        const waitJobMs = job.next_run_at - Date.now();
        await sleep(Math.min(waitJobMs, 2000));
        continue;
      }

      const elapsed = Date.now() - lastDispatchTime;
      const waitMs = Math.max(0, RATE_LIMIT_MS - elapsed);
      if (waitMs > 0) {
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

        if (res.status === 429) {
          const retryMs = parseRetryAfterMs(res.headers.get("retry-after"));
          pauseUntil = Date.now() + retryMs;
          const errMsg = `HTTP 429 rate limited — backing off ${retryMs}ms`;
          if (job.attempts < MAX_ATTEMPTS) {
            stmtRequeueWithBackoff.run(Date.now() + retryMs, res.status, serialized, errMsg, job.id);
          } else {
            stmtMarkFailed.run(res.status, serialized, errMsg, job.id);
          }
          logError(`STK Push 429 for ${job.phone}; pausing ${retryMs}ms`, data);
          pushUiLog({ status: "error", phone: job.phone, reference: job.reference, message: errMsg });
        } else if (!res.ok) {
          const isTransient = res.status >= 500 || res.status === 408;
          const errMsg = `HTTP ${res.status}: ${data.message || serialized}`;
          if (isTransient && job.attempts < MAX_ATTEMPTS) {
            const backoffMs = Math.min(2000 * 2 ** (job.attempts - 1), 15000);
            stmtRequeueWithBackoff.run(Date.now() + backoffMs, res.status, serialized, errMsg, job.id);
            logError(`Transient STK error for ${job.phone} (HTTP ${res.status}), retrying in ${backoffMs}ms`, data);
          } else {
            stmtMarkFailed.run(res.status, serialized, errMsg, job.id);
            logError(`STK Push FAILED for ${job.phone} (HTTP ${res.status})`, data);
            pushUiLog({ status: "error", phone: job.phone, reference: job.reference, message: errMsg });
          }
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
        if (job.attempts < MAX_ATTEMPTS) {
          const backoffMs = Math.min(2000 * 2 ** (job.attempts - 1), 15000);
          stmtRequeueWithBackoff.run(Date.now() + backoffMs, null, null, errMsg, job.id);
          logError(`Network error for ${job.phone}, retrying in ${backoffMs}ms`, err);
        } else {
          stmtMarkFailed.run(null, null, errMsg, job.id);
          logError(`Network error sending STK push to ${job.phone}`, err);
          pushUiLog({ status: "error", phone: job.phone, reference: job.reference, message: errMsg });
        }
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
  const { phones, amount, referencePrefix, channelId, description } = req.body || {};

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
    },
    jobs: stmtRecentJobs.all(),
    logs: recentLogs,
  });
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
