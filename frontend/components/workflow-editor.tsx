"use client";

import { useRouter } from "next/navigation";
import { useEffect, useState } from "react";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { Textarea } from "@/components/ui/textarea";
import { ApiError, createWorkflow, updateWorkflow, validateWorkflow } from "@/lib/api";
import type { ValidationResult } from "@/lib/types";

const starter = `id: greet-someone
description: Says hello, then waits long enough to see it happen.
inputs:
  name:
    type: string
    default: Ada
tasks:
  - id: hello
    type: log
    message: "Hello, {{ inputs.name }}"
  - id: pause
    type: delay
    duration: 1s
    dependsOn: [hello]
  - id: done
    type: log
    message: "Done greeting {{ inputs.name }}"
    dependsOn: [pause]
`;

export function WorkflowEditor({
  workflowId,
  initialYaml,
}: {
  workflowId?: string;
  initialYaml?: string;
}) {
  const router = useRouter();
  const [yaml, setYaml] = useState(initialYaml ?? starter);
  const [validation, setValidation] = useState<ValidationResult | null>(null);
  const [checking, setChecking] = useState(false);
  const [saving, setSaving] = useState(false);

  useEffect(() => {
    setYaml(initialYaml ?? starter);
  }, [initialYaml]);

  useEffect(() => {
    const handle = setTimeout(() => {
      setChecking(true);
      validateWorkflow(yaml)
        .then(setValidation)
        .catch((error: unknown) => {
          const message = error instanceof Error ? error.message : "Could not validate";
          setValidation({ valid: false, errors: [message], workflow: null });
        })
        .finally(() => setChecking(false));
    }, 350);
    return () => clearTimeout(handle);
  }, [yaml]);

  async function save() {
    setSaving(true);
    try {
      const saved = workflowId ? await updateWorkflow(workflowId, yaml) : await createWorkflow(yaml);
      toast.success(workflowId ? "Workflow updated" : "Workflow created");
      if (!workflowId) router.push(`/workflows/${saved.id}`);
      else router.refresh();
    } catch (error) {
      if (error instanceof ApiError) {
        toast.error(error.details[0] ?? error.message);
      } else {
        toast.error("Could not save the workflow");
      }
    } finally {
      setSaving(false);
    }
  }

  const preview = validation?.workflow;

  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,1.4fr)_minmax(280px,0.8fr)]">
      <div className="overflow-hidden rounded-xl border border-border bg-card">
        <div className="flex items-center justify-between border-b border-border px-3 py-2">
          <span className="font-code text-xs text-muted-foreground">workflow.yaml</span>
          <span className="text-xs text-muted-foreground">{checking ? "checking…" : validation?.valid ? "valid" : "invalid"}</span>
        </div>
        <Textarea
          value={yaml}
          onChange={(event) => setYaml(event.target.value)}
          spellCheck={false}
          className="min-h-[440px] rounded-none border-0 bg-transparent px-3 py-3 font-code text-[13px] leading-6 focus-visible:ring-0"
        />
      </div>
      <div className="flex flex-col gap-3">
        <div className="rounded-xl border border-border bg-card p-4">
          <p className="text-sm font-medium">{preview?.id ?? "Preview"}</p>
          <p className="mt-1 text-sm text-muted-foreground">
            {preview?.description || "The parsed workflow shows up here."}
          </p>
          {preview?.schedule ? (
            <p className="mt-3 font-code text-xs text-primary">cron {preview.schedule}</p>
          ) : null}
          {preview ? (
            <ol className="mt-4 space-y-2">
              {preview.tasks.map((task) => (
                <li key={task.id} className="rounded-md border border-border px-3 py-2">
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-code text-xs">{task.id}</span>
                    <span className="text-xs text-muted-foreground">{task.type}</span>
                  </div>
                  {task.dependsOn.length > 0 ? (
                    <p className="mt-1 text-xs text-muted-foreground">after {task.dependsOn.join(", ")}</p>
                  ) : (
                    <p className="mt-1 text-xs text-muted-foreground">root</p>
                  )}
                </li>
              ))}
            </ol>
          ) : null}
          {validation && !validation.valid ? (
            <ul className="mt-4 space-y-1 text-sm text-bad">
              {validation.errors.map((error) => (
                <li key={error}>{error}</li>
              ))}
            </ul>
          ) : null}
        </div>
        <Button onClick={save} disabled={saving || !validation?.valid}>
          {saving ? "Saving…" : workflowId ? "Save changes" : "Create workflow"}
        </Button>
      </div>
    </div>
  );
}
