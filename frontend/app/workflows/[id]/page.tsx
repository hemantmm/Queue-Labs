"use client";

import Link from "next/link";
import { useParams, useRouter } from "next/navigation";
import { useCallback, useEffect, useState } from "react";
import { toast } from "sonner";
import { StatusBadge } from "@/components/status-badge";
import { TriggerButton } from "@/components/trigger-dialog";
import { Button } from "@/components/ui/button";
import { WorkflowEditor } from "@/components/workflow-editor";
import { ApiError, deleteWorkflow, eventsUrl, getWorkflow, listExecutions } from "@/lib/api";
import { formatDuration, formatWhen } from "@/lib/format";
import type { ExecutionSummary, WorkflowDetail } from "@/lib/types";
import { useEventStream } from "@/lib/use-event-stream";

export default function WorkflowPage() {
  const params = useParams<{ id: string }>();
  const router = useRouter();
  const id = decodeURIComponent(params.id);
  const [workflow, setWorkflow] = useState<WorkflowDetail | null>(null);
  const [executions, setExecutions] = useState<ExecutionSummary[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [now, setNow] = useState(() => Date.now());

  const refresh = useCallback(() => {
    getWorkflow(id)
      .then((next) => {
        setWorkflow(next);
        setError(null);
      })
      .catch((reason: unknown) => {
        setError(reason instanceof ApiError ? reason.message : "Could not load the workflow");
      });
    listExecutions(id)
      .then(setExecutions)
      .catch(() => setExecutions([]));
  }, [id]);

  useEffect(() => {
    refresh();
    const timer = setInterval(() => {
      setNow(Date.now());
      refresh();
    }, 5000);
    return () => clearInterval(timer);
  }, [refresh]);

  useEventStream(eventsUrl(), refresh);

  async function remove() {
    if (!confirm(`Delete ${id}? Past executions go with it.`)) return;
    try {
      await deleteWorkflow(id);
      toast.success("Workflow deleted");
      router.push("/");
    } catch (reason) {
      toast.error(reason instanceof ApiError ? reason.message : "Could not delete");
    }
  }

  if (error && !workflow) {
    return (
      <div className="mx-auto max-w-6xl px-4 py-8 md:px-8">
        <p className="text-bad">{error}</p>
        <Link href="/" className="mt-3 inline-block text-sm underline">
          Back to workflows
        </Link>
      </div>
    );
  }

  if (!workflow) {
    return <div className="mx-auto max-w-6xl px-4 py-8 text-sm text-muted-foreground md:px-8">Loading workflow…</div>;
  }

  return (
    <div className="mx-auto w-full max-w-6xl px-4 py-6 md:px-8 md:py-8">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div>
          <p className="text-xs tracking-[0.14em] text-muted-foreground uppercase">Workflow</p>
          <h1 className="mt-1 font-heading text-4xl tracking-tight">{workflow.id}</h1>
          <p className="mt-2 max-w-xl text-sm text-muted-foreground">
            {workflow.description || "No description"} {workflow.schedule ? `· cron ${workflow.schedule} UTC` : "· manual only"}
          </p>
        </div>
        <div className="flex gap-2">
          <TriggerButton workflowId={workflow.id} inputs={workflow.inputs} />
          <Button variant="outline" onClick={remove}>
            Delete
          </Button>
        </div>
      </div>

      <div className="mt-6">
        <WorkflowEditor workflowId={workflow.id} initialYaml={workflow.yaml} />
      </div>

      <section className="mt-8">
        <h2 className="text-sm font-medium">Recent executions</h2>
        {executions.length === 0 ? (
          <p className="mt-3 text-sm text-muted-foreground">No runs yet. Trigger one and the graph will move.</p>
        ) : (
          <ul className="mt-3 divide-y divide-border rounded-xl border border-border">
            {executions.map((execution) => (
              <li key={execution.id}>
                <Link href={`/executions/${execution.id}`} className="flex items-center justify-between gap-3 px-4 py-3 hover:bg-accent">
                  <div>
                    <p className="font-code text-xs">{execution.id.slice(0, 8)}</p>
                    <p className="text-xs text-muted-foreground">
                      {execution.triggerType.toLowerCase()} · {formatWhen(execution.createdAt, now)} · {formatDuration(execution.startedAt, execution.finishedAt, now)}
                    </p>
                  </div>
                  <StatusBadge status={execution.status} />
                </Link>
              </li>
            ))}
          </ul>
        )}
      </section>
    </div>
  );
}
