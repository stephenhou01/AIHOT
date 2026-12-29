#!/usr/bin/env node
// Run one on-demand pipeline batch (or loop until done) on this machine against the configured DATABASE_URL.
// Same engine as POST /api/pipeline/batch; for hosts without a Vercel function driver.
//
//   node --env-file=/path/to/pipeline-local.env scripts/run-pipeline-batch.ts
//   node --env-file=... scripts/run-pipeline-batch.ts --until-done --cap-min=90
//   node --env-file=... scripts/run-pipeline-batch.ts --budget=60
//   node --env-file=... scripts/run-pipeline-batch.ts --status
import { installModules } from "@aihot/backend/modules";
import { SERVER_MODULES } from "@aihot/site/modules/server";
import { closeDb } from "@aihot/backend/db";
import { stopBoss } from "@aihot/backend/jobs/queue";
import { MAX_BATCH_MS, pipelineStatus, runBatch } from "@aihot/backend/jobs/batch";

installModules(SERVER_MODULES);

const args = process.argv.slice(2);
const untilDone = args.includes("--until-done");
const statusOnly = args.includes("--status");
const budgetArg = args.find((a) => a.startsWith("--budget="));
const capArg = args.find((a) => a.startsWith("--cap-min="));
const budgetMs = budgetArg
  ? Math.min(Number(budgetArg.slice("--budget=".length)) * 1000, MAX_BATCH_MS)
  : undefined;
const capMin = capArg ? Number(capArg.slice("--cap-min=".length)) : 90;

function summarize(report: Awaited<ReturnType<typeof runBatch>>) {
  const jobs: Record<string, string> = {};
  for (const [q, j] of Object.entries(report.jobs ?? {})) {
    if (j.completed || j.failed) jobs[q] = `${j.completed}${j.failed ? `/${j.failed}f` : ""}`;
  }
  return {
    done: report.done,
    retryAfter: report.retryAfterSeconds,
    elapsedS: Math.round((report.elapsedMs ?? 0) / 1000),
    valves: report.valves,
    jobs,
    pending: {
      articlesAwaitingAnalysis: report.pending?.articlesAwaitingAnalysis,
      articlesAwaitingGrouping: report.pending?.articlesAwaitingGrouping,
      sourcesDue: report.pending?.sourcesDue,
      blocked: report.pending?.blocked,
    },
    errors: (report.errors ?? []).slice(0, 5),
    schedules: (report.schedules ?? [])
      .filter((s) => s.status !== "skipped" || s.reason === "running elsewhere")
      .map((s) => ({ name: s.name, status: s.status, ms: s.ms, reason: s.reason })),
  };
}

function silenceStdoutLogs<T>(fn: () => Promise<T>): Promise<T> {
  const original = console.log;
  console.log = (...args: unknown[]) => {
    console.error(...args);
  };
  return fn().finally(() => {
    console.log = original;
  });
}

try {
  if (statusOnly) {
    const status = await silenceStdoutLogs(() => pipelineStatus());
    console.log(JSON.stringify({ ok: true, ...status }, null, 2));
  } else if (!untilDone) {
    const report = await silenceStdoutLogs(() => runBatch({ budgetMs }));
    console.log(JSON.stringify({ ok: true, ...summarize(report), rawPending: report.pending }, null, 2));
  } else {
    const start = Date.now();
    const deadline = start + capMin * 60_000;
    const calls: unknown[] = [];
    let done = false;
    while (Date.now() < deadline) {
      const t0 = Date.now();
      const report = await silenceStdoutLogs(() => runBatch({ budgetMs }));
      const summary = { call: calls.length + 1, wallS: Math.round((Date.now() - t0) / 100) / 10, ...summarize(report) };
      calls.push(summary);
      console.error(JSON.stringify(summary));
      if (report.done) {
        done = true;
        break;
      }
      const wait = Math.min(report.retryAfterSeconds ?? (report.errors?.length ? 30 : 2), 300);
      if (Date.now() + wait * 1000 >= deadline) break;
      await new Promise((r) => setTimeout(r, wait * 1000));
    }
    const status = await silenceStdoutLogs(() => pipelineStatus());
    console.log(
      JSON.stringify(
        {
          done,
          calls: calls.length,
          totalMin: Math.round((Date.now() - start) / 600) / 100,
          perCall: calls,
          status: {
            valves: status.valves,
            lastSuccessfulCollectionAt: status.lastSuccessfulCollectionAt,
            pending: status.pending,
            last24h: status.last24h,
          },
        },
        null,
        2,
      ),
    );
  }
} finally {
  await stopBoss();
  await closeDb();
}
