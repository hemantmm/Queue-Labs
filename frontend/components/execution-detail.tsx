"use client";

import Link from "next/link";
import { useCallback, useEffect, useState } from "react";
import { DagView } from "@/components/dag-view";
import { StatusBadge } from "@/components/status-badge";
import { ScrollArea } from "@/components/ui/scroll-area";
import { ApiError, eventsUrl, getExecution } from "@/lib/api";
import { formatDuration, formatInputs, formatWhen } from "@/lib/format";
import type { ExecutionDetail, TaskView } from "@/lib/types";
import { useEventStream } from "@/lib/use-event-stream";
import { cn } from "cn";

export function ExecutionDetailView({ id }: { id: string }) {
  const [execution, setExecution] = useState<ExecutionDetail | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [selected, setSelected] = useState<string | null>(null);
  const [now, setNow] = useState(() => Date.now());

  const refresh = useCallback(() => {
    getExecution(id)
      .then((next) => {
        setExecution(next);
        setError(null);
        setSelected((current) => {
          if (current && next.tasks.some((task) => task.taskId === current)) return current;
          const active = next.tasks.find((task) => task.status === "RUNNING" || task.status === "RETRYING");
          return active?.taskId ?? next.tasks[0]?.taskId ?? null;
        });
      })
      .catch((reason: unknown) => {
        setError(reason instanceof ApiError ? reason.message : "Could not load this execution");
      });
  }, [id]);

  useEffect(() => {
    refresh();
  }, [refresh]);

  useEventStream(eventsUrl(id), refresh);

  useEffect(() => {
    const timer = setInterval(() => {
      setNow(Date.now());
      refresh();
    }, 4000);
    return () => clearInterval(timer);
  }, [refresh]);

  if (error && !execution) {
    return (
      <Page>
        <p className="text-bad">{error}</p>
        <button type="button" className="mt-3 text-sm underline" onClick={refresh}>
          Try again
        </button>
      </Page>
    );
  }

  if (!execution) {
    return (
      <Page>
        <p className="text-sm text-muted-foreground">Loading execution…</p>
      </Page>
    );
  }

  const task = execution.tasks.find((item) => item.taskId === selected) ?? null;
  const live = execution.status === "RUNNING" || execution.status === "RETRYING" || execution.status === "CREATED";

  return (
    <Page>
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div>
          <p className="text-xs tracking-[0.14em] text-muted-foreground uppercase">Execution</p>
          <h1 className="mt-1 font-heading text-3xl tracking-tight">
            <Link href={`/workflows/${execution.workflowId}`} className="hover:underline">
              {execution.workflowId}
            </Link>
          </h1>
          <p className="mt-2 text-sm text-muted-foreground">
            {execution.triggerType.toLowerCase()} · {formatDuration(execution.startedAt ?? execution.createdAt, live ? null : execution.finishedAt, now)} · {formatInputs(execution.inputs)}
          </p>
        </div>
        <StatusBadge status={execution.status} className="px-3 py-1 text-xs" />
      </div>

      <section className="mt-6 rounded-xl border border-border bg-card p-4">
        <div className="mb-2 flex items-center justify-between">
          <h2 className="text-sm font-medium">Task graph</h2>
          <span className="text-xs text-muted-foreground">{live ? "live" : formatWhen(execution.finishedAt, now)}</span>
        </div>
        <DagView tasks={execution.tasks} selected={selected} onSelect={setSelected} />
      </section>

      <section className="mt-4 grid gap-4 lg:grid-cols-[280px_minmax(0,1fr)]">
        <ul className="space-y-2">
          {execution.tasks.map((item) => (
            <li key={item.id}>
              <button
                type="button"
                onClick={() => setSelected(item.taskId)}
                className={cn(
                  "flex w-full items-center justify-between gap-2 rounded-lg border border-border px-3 py-2 text-left hover:bg-accent",
                  selected === item.taskId && "bg-accent",
                )}
              >
                <span className="font-code text-xs">{item.taskId}</span>
                <StatusBadge status={item.status} />
              </button>
            </li>
          ))}
        </ul>
        <TaskLogs task={task} now={now} />
      </section>
    </Page>
  );
}

function TaskLogs({ task, now }: { task: TaskView | null; now: number }) {
  if (!task) {
    return <div className="rounded-xl border border-border bg-card p-4 text-sm text-muted-foreground">Select a task.</div>;
  }
  return (
    <div className="overflow-hidden rounded-xl border border-border bg-card">
      <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border px-4 py-3">
        <div>
          <p className="font-code text-sm">{task.taskId}</p>
          <p className="text-xs text-muted-foreground">
            {task.workerId ? `on ${task.workerId}` : "unassigned"}
            {task.startedAt ? ` · ${formatDuration(task.startedAt, task.finishedAt, now)}` : ""}
            {task.nextAttemptAt && task.status === "RETRYING" ? ` · next try ${formatWhen(task.nextAttemptAt, now)}` : ""}
          </p>
        </div>
        <StatusBadge status={task.status} />
      </div>
      {task.error ? <p className="border-b border-border px-4 py-2 text-sm text-bad">{task.error}</p> : null}
      <ScrollArea className="h-72">
        <div className="space-y-1 px-4 py-3 font-code text-xs leading-5">
          {task.logs.length === 0 ? (
            <p className="text-muted-foreground">No log lines yet.</p>
          ) : (
            task.logs.map((line) => (
              <p key={line.id} className={cn(line.stream === "STDERR" && "text-bad", line.stream === "SYSTEM" && "text-muted-foreground")}>
                <span className="mr-2 text-skip">{line.stream === "SYSTEM" ? "•" : line.stream === "STDERR" ? "!" : " "}</span>
                {line.message}
              </p>
            ))
          )}
        </div>
      </ScrollArea>
      {task.outputs && Object.keys(task.outputs).length > 0 ? (
        <pre className="max-h-40 overflow-auto border-t border-border px-4 py-3 font-code text-xs text-muted-foreground">
          {JSON.stringify(task.outputs, null, 2)}
        </pre>
      ) : null}
    </div>
  );
}

function Page({ children }: { children: React.ReactNode }) {
  return <div className="mx-auto w-full max-w-6xl px-4 py-6 md:px-8 md:py-8">{children}</div>;
}
