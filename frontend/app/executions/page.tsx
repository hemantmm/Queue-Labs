"use client";

import Link from "next/link";
import { useCallback, useEffect, useState } from "react";
import { StatusBadge } from "@/components/status-badge";
import { ApiError, eventsUrl, listExecutions } from "@/lib/api";
import { formatDuration, formatWhen } from "@/lib/format";
import type { ExecutionSummary } from "@/lib/types";
import { useEventStream } from "@/lib/use-event-stream";

export default function ExecutionsPage() {
  const [executions, setExecutions] = useState<ExecutionSummary[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [now, setNow] = useState(() => Date.now());

  const refresh = useCallback(() => {
    listExecutions()
      .then((next) => {
        setExecutions(next);
        setError(null);
      })
      .catch((reason: unknown) => {
        setError(reason instanceof ApiError ? reason.message : "Could not load executions");
      });
  }, []);

  useEffect(() => {
    refresh();
    const timer = setInterval(() => {
      setNow(Date.now());
      refresh();
    }, 4000);
    return () => clearInterval(timer);
  }, [refresh]);

  useEventStream(eventsUrl(), refresh);

  return (
    <div className="mx-auto w-full max-w-6xl px-4 py-6 md:px-8 md:py-8">
      <p className="text-xs tracking-[0.14em] text-muted-foreground uppercase">Runs</p>
      <h1 className="mt-1 font-heading text-4xl tracking-tight">Executions</h1>
      <p className="mt-2 max-w-xl text-sm text-muted-foreground">
        Every manual trigger and cron fire is a row. Open one to watch tasks move from created to success.
      </p>

      {error ? (
        <div className="mt-6">
          <p className="text-sm text-bad">{error}</p>
          <button type="button" className="mt-2 text-sm underline" onClick={refresh}>
            Retry
          </button>
        </div>
      ) : null}

      {executions === null && !error ? <p className="mt-6 text-sm text-muted-foreground">Loading executions…</p> : null}

      {executions && executions.length === 0 ? (
        <p className="mt-6 text-sm text-muted-foreground">No executions yet. Trigger a workflow from the list.</p>
      ) : null}

      {executions && executions.length > 0 ? (
        <ul className="mt-6 divide-y divide-border overflow-hidden rounded-xl border border-border bg-card">
          {executions.map((execution) => {
            const live = execution.status === "RUNNING" || execution.status === "RETRYING" || execution.status === "CREATED";
            return (
              <li key={execution.id}>
                <Link href={`/executions/${execution.id}`} className="flex flex-wrap items-center justify-between gap-3 px-4 py-3 hover:bg-accent">
                  <div className="min-w-0">
                    <p className="font-code text-sm">{execution.workflowId}</p>
                    <p className="text-xs text-muted-foreground">
                      {execution.triggerType.toLowerCase()} · {formatWhen(execution.createdAt, now)} · {formatDuration(execution.startedAt ?? execution.createdAt, live ? null : execution.finishedAt, now)}
                    </p>
                  </div>
                  <StatusBadge status={execution.status} />
                </Link>
              </li>
            );
          })}
        </ul>
      ) : null}
    </div>
  );
}
