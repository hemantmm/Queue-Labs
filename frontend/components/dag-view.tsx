"use client";

import { cn } from "cn";
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { StatusBadge } from "@/components/status-badge";
import type { TaskView } from "@/lib/types";

interface Edge {
  key: string;
  x1: number;
  y1: number;
  x2: number;
  y2: number;
  live: boolean;
}

function layersOf(tasks: TaskView[]): TaskView[][] {
  const byId = new Map(tasks.map((task) => [task.taskId, task]));
  const depth = new Map<string, number>();

  function visit(id: string, stack: Set<string>): number {
    const known = depth.get(id);
    if (known !== undefined) return known;
    if (stack.has(id)) return 0;
    stack.add(id);
    const task = byId.get(id);
    const deps = task?.dependsOn ?? [];
    const value = deps.length === 0 ? 0 : 1 + Math.max(...deps.map((dep) => visit(dep, stack)));
    stack.delete(id);
    depth.set(id, value);
    return value;
  }

  for (const task of tasks) visit(task.taskId, new Set());
  const count = Math.max(0, ...depth.values()) + (tasks.length ? 1 : 0);
  const layers: TaskView[][] = Array.from({ length: count }, () => []);
  for (const task of tasks) layers[depth.get(task.taskId) ?? 0].push(task);
  return layers;
}

const borderFor: Record<TaskView["status"], string> = {
  CREATED: "border-border",
  RUNNING: "border-run",
  SUCCESS: "border-ok",
  FAILED: "border-bad",
  RETRYING: "border-retry",
  SKIPPED: "border-border border-dashed",
};

export function DagView({
  tasks,
  selected,
  onSelect,
}: {
  tasks: TaskView[];
  selected: string | null;
  onSelect: (taskId: string) => void;
}) {
  const layers = useMemo(() => layersOf(tasks), [tasks]);
  const containerRef = useRef<HTMLDivElement>(null);
  const nodes = useRef(new Map<string, HTMLButtonElement>());
  const [edges, setEdges] = useState<Edge[]>([]);

  const measure = useCallback(() => {
    const container = containerRef.current;
    if (!container) return;
    const bounds = container.getBoundingClientRect();
    const next: Edge[] = [];
    for (const task of tasks) {
      const target = nodes.current.get(task.taskId);
      if (!target) continue;
      const to = target.getBoundingClientRect();
      for (const dependency of task.dependsOn) {
        const source = nodes.current.get(dependency);
        if (!source) continue;
        const from = source.getBoundingClientRect();
        next.push({
          key: `${dependency}->${task.taskId}`,
          x1: from.right - bounds.left,
          y1: from.top + from.height / 2 - bounds.top,
          x2: to.left - bounds.left,
          y2: to.top + to.height / 2 - bounds.top,
          live: task.status === "RUNNING" || task.status === "SUCCESS" || task.status === "RETRYING",
        });
      }
    }
    setEdges(next);
  }, [tasks]);

  useLayoutEffect(() => {
    measure();
  }, [measure, selected, layers]);

  useEffect(() => {
    window.addEventListener("resize", measure);
    return () => window.removeEventListener("resize", measure);
  }, [measure]);

  return (
    <div className="overflow-x-auto">
      <div ref={containerRef} className="relative inline-flex min-w-full">
        <svg className="pointer-events-none absolute inset-0 h-full w-full">
          {edges.map((edge) => (
            <path
              key={edge.key}
              d={`M ${edge.x1} ${edge.y1} C ${(edge.x1 + edge.x2) / 2} ${edge.y1}, ${(edge.x1 + edge.x2) / 2} ${edge.y2}, ${edge.x2} ${edge.y2}`}
              fill="none"
              stroke={edge.live ? "#d6f25c" : "#3c4b40"}
              strokeWidth="1.5"
            />
          ))}
        </svg>
        <div className="relative flex items-stretch gap-14 px-1 py-3">
          {layers.map((layer, index) => (
            <div key={index} className="flex flex-col justify-center gap-3">
              {layer.map((task) => {
                const active = selected === task.taskId;
                return (
                  <button
                    key={task.taskId}
                    type="button"
                    ref={(node) => {
                      if (node) nodes.current.set(task.taskId, node);
                      else nodes.current.delete(task.taskId);
                    }}
                    onClick={() => onSelect(task.taskId)}
                    className={cn(
                      "w-48 rounded-lg border bg-card px-3 py-2.5 text-left shadow-sm transition-colors hover:bg-accent",
                      borderFor[task.status],
                      active && "ring-2 ring-primary",
                    )}
                  >
                    <div className="flex items-start justify-between gap-2">
                      <span className="font-code text-xs">{task.taskId}</span>
                      <StatusBadge status={task.status} />
                    </div>
                    <p className="mt-2 text-xs text-muted-foreground">
                      {task.type}
                      {task.attempt > 0 ? ` · attempt ${task.attempt}/${task.maxAttempts}` : ""}
                    </p>
                  </button>
                );
              })}
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}
