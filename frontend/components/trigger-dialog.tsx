"use client";

import { useRouter } from "next/navigation";
import { useState } from "react";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { ApiError, triggerWorkflow } from "@/lib/api";
import type { InputField } from "@/lib/types";

export function TriggerButton({ workflowId, inputs }: { workflowId: string; inputs: InputField[] }) {
  const router = useRouter();
  const [open, setOpen] = useState(false);
  const [running, setRunning] = useState(false);
  const [values, setValues] = useState<Record<string, string>>(() => initialValues(inputs));

  async function run(next: Record<string, unknown>) {
    setRunning(true);
    try {
      const execution = await triggerWorkflow(workflowId, next);
      toast.success("Execution queued");
      setOpen(false);
      router.push(`/executions/${execution.id}`);
    } catch (error) {
      if (error instanceof ApiError) toast.error(error.details[0] ?? error.message);
      else toast.error("Could not trigger the workflow");
    } finally {
      setRunning(false);
    }
  }

  function start() {
    if (inputs.length === 0) {
      void run({});
      return;
    }
    setValues(initialValues(inputs));
    setOpen(true);
  }

  function submit() {
    const payload: Record<string, unknown> = {};
    for (const input of inputs) {
      const raw = values[input.name] ?? "";
      if (raw === "" && !input.required) continue;
      if (input.type === "number") payload[input.name] = Number(raw);
      else if (input.type === "boolean") payload[input.name] = raw === "true";
      else payload[input.name] = raw;
    }
    void run(payload);
  }

  return (
    <>
      <Button onClick={start} disabled={running}>
        {running ? "Queuing…" : "Trigger"}
      </Button>
      <Dialog open={open} onOpenChange={setOpen}>
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>Run {workflowId}</DialogTitle>
            <DialogDescription>
              Defaults come from the workflow. This run does not change the saved YAML.
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-3">
            {inputs.map((input) => (
              <div key={input.name} className="space-y-1.5">
                <Label htmlFor={`input-${input.name}`}>
                  {input.name}
                  <span className="font-normal text-muted-foreground"> {input.type}</span>
                </Label>
                {input.type === "boolean" ? (
                  <Button
                    type="button"
                    variant={values[input.name] === "true" ? "default" : "outline"}
                    onClick={() =>
                      setValues((current) => ({
                        ...current,
                        [input.name]: current[input.name] === "true" ? "false" : "true",
                      }))
                    }
                  >
                    {values[input.name] === "true" ? "true" : "false"}
                  </Button>
                ) : (
                  <Input
                    id={`input-${input.name}`}
                    type={input.type === "number" ? "number" : "text"}
                    value={values[input.name] ?? ""}
                    onChange={(event) =>
                      setValues((current) => ({ ...current, [input.name]: event.target.value }))
                    }
                  />
                )}
              </div>
            ))}
          </div>
          <DialogFooter>
            <Button onClick={submit} disabled={running}>
              {running ? "Queuing…" : "Run now"}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </>
  );
}

function initialValues(inputs: InputField[]): Record<string, string> {
  const values: Record<string, string> = {};
  for (const input of inputs) {
    if (input.defaultValue === null || input.defaultValue === undefined) values[input.name] = "";
    else values[input.name] = String(input.defaultValue);
  }
  return values;
}
