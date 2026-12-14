"use client";

import Link from "next/link";
import { useCallback, useEffect, useState } from "react";
import { StatusBadge } from "@/components/status-badge";
import { buttonVariants } from "@/components/ui/button";
import { ApiError, eventsUrl, listWorkflows } from "@/lib/api";
import { formatWhen } from "@/lib/format";
import type { WorkflowSummary } from "@/lib/types";
import { useEventStream } from "@/lib/use-event-stream";
import { cn } from "cn";

export default function HomePage() {
  const [workflows, setWorkflows] = useState<WorkflowSummary[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [now, setNow] = useState(() => Date.now());

  const refresh = useCallback(() => {
    listWorkflows()
      .then((next) => {
        setWorkflows(next);
        setError(null);
      })
      .catch((reason: unknown) => {
        setError(reason instanceof ApiError ? reason.message : "The API is not reachable");
      });
  }, []);

  useEffect(() => {
    refresh();
    const timer = setInterval(() => {
      setNow(Date.now());
      refresh();
    }, 5000);
    return () => clearInterval(timer);
  }, [refresh]);

  useEventStream(eventsUrl(), refresh);

  return (
    <div className="mx-auto w-full max-w-6xl px-4 py-6 md:px-8 md:py-8">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <p className="text-xs tracking-[0.14em] text-muted-foreground uppercase">Control plane</p>
          <h1 className="mt-1 font-heading text-4xl tracking-tight">Workflows</h1>
          <p className="mt-2 max-w-xl text-sm text-muted-foreground">
            Define a DAG in YAML. Manual runs and cron both land in the same Postgres queue, and any free worker can claim the next ready task.
          </p>
        </div>
        <Link href="/workflows/new" className={cn(buttonVariants())}>
          New workflow
        </Link>
      </div>

      {error ? (
        <div className="mt-8 rounded-xl border border-bad/40 bg-card p-4">
          <p className="text-sm text-bad">{error}</p>
          <p className="mt-1 text-sm text-muted-foreground">Start the API, then retry. The dashboard talks to {process.env.NEXT_PUBLIC_API_BASE ?? "http://localhost:8091"}.</p>
          <button type="button" className="mt-3 text-sm underline" onClick={refresh}>
            Retry
          </button>
        </div>
      ) : null}

      {workflows === null && !error ? (
        <p className="mt-8 text-sm text-muted-foreground">Loading workflows…</p>
      ) : null}

      {workflows && workflows.length === 0 ? (
        <div className="mt-8 rounded-xl border border-dashed border-border p-8">
          <p className="font-heading text-2xl">Nothing queued yet</p>
          <p className="mt-2 max-w-md text-sm text-muted-foreground">
            The examples are seeded on API startup. If the database is empty, write a workflow and trigger it.
          </p>
        </div>
      ) : null}

      {workflows && workflows.length > 0 ? (
        <ul className="mt-8 grid gap-3 md:grid-cols-2">
          {workflows.map((workflow) => (
            <li key={workflow.id}>
              <Link
                href={`/workflows/${workflow.id}`}
                className="block h-full rounded-xl border border-border bg-card p-4 transition-colors hover:bg-accent"
              >
                <div className="flex items-start justify-between gap-3">
                  <h2 className="font-code text-sm">{workflow.id}</h2>
                  {workflow.latestExecution ? <StatusBadge status={workflow.latestExecution.status} /> : <span className="text-xs text-muted-foreground">never run</span>}
                </div>
                <p className="mt-2 min-h-10 text-sm text-muted-foreground">{workflow.description || "No description"}</p>
                <p className="mt-4 text-xs text-muted-foreground">
                  {workflow.taskCount} tasks · {workflow.schedule ? `cron ${workflow.schedule}` : "manual only"}
                  {workflow.latestExecution ? ` · last run ${formatWhen(workflow.latestExecution.createdAt, now)}` : ""}
                </p>
              </Link>
            </li>
          ))}
        </ul>
      ) : null}
    </div>
  );
}
