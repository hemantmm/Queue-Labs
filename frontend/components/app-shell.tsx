"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { useCallback, useEffect, useState } from "react";
import { eventsUrl, listWorkers } from "@/lib/api";
import type { WorkerInfo } from "@/lib/types";
import { useEventStream } from "@/lib/use-event-stream";
import { cn } from "cn";

const links = [
  { href: "/", label: "Workflows", match: (path: string) => path === "/" || path.startsWith("/workflows") },
  { href: "/executions", label: "Executions", match: (path: string) => path.startsWith("/executions") },
];

export function AppShell({ children }: { children: React.ReactNode }) {
  const pathname = usePathname();
  const [workers, setWorkers] = useState<WorkerInfo[]>([]);

  const refreshWorkers = useCallback(() => {
    listWorkers()
      .then(setWorkers)
      .catch(() => setWorkers([]));
  }, []);

  useEffect(() => {
    refreshWorkers();
    const timer = setInterval(refreshWorkers, 5000);
    return () => clearInterval(timer);
  }, [refreshWorkers]);

  useEventStream(eventsUrl(), refreshWorkers);

  return (
    <div className="min-h-dvh md:grid md:grid-cols-[232px_1fr]">
      <aside className="border-b border-border bg-sidebar md:sticky md:top-0 md:flex md:h-dvh md:flex-col md:border-r md:border-b-0">
        <div className="flex items-center justify-between gap-4 px-4 py-4 md:block md:px-5 md:pt-6">
          <Link href="/" className="flex items-center gap-2.5">
            <span className="inline-block size-3 rotate-45 bg-primary" />
            <span className="font-heading text-xl tracking-tight">Minikestra</span>
          </Link>
          <nav className="flex gap-1 md:mt-8 md:flex-col">
            {links.map((link) => {
              const active = link.match(pathname);
              return (
                <Link
                  key={link.href}
                  href={link.href}
                  className={cn(
                    "rounded-md px-2.5 py-1.5 text-sm text-muted-foreground transition-colors hover:bg-accent hover:text-foreground",
                    active && "bg-accent text-foreground",
                  )}
                >
                  {link.label}
                </Link>
              );
            })}
          </nav>
        </div>
        <div className="flex flex-wrap gap-x-3 gap-y-1 px-4 pb-3 md:hidden">
          {workers.map((worker) => (
            <span key={worker.id} className="flex items-center gap-1.5 text-xs text-muted-foreground">
              <span className={cn("size-1.5 rounded-full", worker.healthy ? "bg-ok" : "bg-bad")} />
              <span className="font-code">{worker.id}</span>
            </span>
          ))}
        </div>
        <div className="hidden px-5 pb-5 md:mt-auto md:block">
          <p className="mb-2 text-[11px] tracking-[0.14em] text-muted-foreground uppercase">Workers</p>
          {workers.length === 0 ? (
            <p className="text-sm text-muted-foreground">No heartbeat yet</p>
          ) : (
            <ul className="space-y-2">
              {workers.map((worker) => (
                <li key={worker.id} className="flex items-center justify-between gap-2 text-sm">
                  <span className="flex min-w-0 items-center gap-2">
                    <span className={cn("size-1.5 shrink-0 rounded-full", worker.healthy ? "bg-ok" : "bg-bad")} />
                    <span className="truncate font-code text-xs">{worker.id}</span>
                  </span>
                  <span className="text-xs text-muted-foreground">
                    {worker.runningTasks}/{worker.concurrency}
                  </span>
                </li>
              ))}
            </ul>
          )}
        </div>
      </aside>
      <div className="min-w-0">{children}</div>
    </div>
  );
}
