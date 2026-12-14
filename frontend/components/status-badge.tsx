import { cn } from "cn";
import type { TaskStatus } from "@/lib/types";

const tones: Record<TaskStatus, string> = {
  CREATED: "bg-muted text-muted-foreground",
  RUNNING: "bg-run/15 text-run",
  SUCCESS: "bg-ok/15 text-ok",
  FAILED: "bg-bad/15 text-bad",
  RETRYING: "bg-retry/15 text-retry",
  SKIPPED: "bg-muted text-skip",
};

export function StatusBadge({ status, className }: { status: TaskStatus; className?: string }) {
  return (
    <span
      className={cn(
        "inline-flex items-center gap-1.5 rounded-full px-2 py-0.5 text-[11px] font-medium tracking-wide",
        tones[status],
        className,
      )}
    >
      <span
        className={cn(
          "size-1.5 rounded-full bg-current",
          status === "RUNNING" && "animate-pulse",
        )}
      />
      {status.toLowerCase()}
    </span>
  );
}
