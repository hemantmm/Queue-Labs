import type {
  ExecutionDetail,
  ExecutionSummary,
  ValidationResult,
  WorkerInfo,
  WorkflowDetail,
  WorkflowSummary,
} from "@/lib/types";

export const API_BASE = process.env.NEXT_PUBLIC_API_BASE ?? "http://localhost:8091";

export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
    readonly details: string[] = [],
  ) {
    super(message);
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, {
    ...init,
    headers: {
      Accept: "application/json",
      ...(init?.body ? { "Content-Type": "application/json" } : {}),
      ...init?.headers,
    },
    cache: "no-store",
  });
  if (!response.ok) {
    let message = response.statusText || "Request failed";
    let details: string[] = [];
    try {
      const body = (await response.json()) as { error?: string; details?: string[] };
      if (body.error) message = body.error;
      if (body.details) details = body.details;
    } catch {
      // The body was not JSON.
    }
    throw new ApiError(message, response.status, details);
  }
  if (response.status === 204) {
    return undefined as T;
  }
  return (await response.json()) as T;
}

export function listWorkflows() {
  return request<WorkflowSummary[]>("/api/workflows");
}

export function getWorkflow(id: string) {
  return request<WorkflowDetail>(`/api/workflows/${encodeURIComponent(id)}`);
}

export function createWorkflow(yaml: string) {
  return request<WorkflowDetail>("/api/workflows", {
    method: "POST",
    body: JSON.stringify({ yaml }),
  });
}

export function updateWorkflow(id: string, yaml: string) {
  return request<WorkflowDetail>(`/api/workflows/${encodeURIComponent(id)}`, {
    method: "PUT",
    body: JSON.stringify({ yaml }),
  });
}

export function deleteWorkflow(id: string) {
  return request<void>(`/api/workflows/${encodeURIComponent(id)}`, { method: "DELETE" });
}

export function validateWorkflow(yaml: string) {
  return request<ValidationResult>("/api/workflows/validate", {
    method: "POST",
    body: JSON.stringify({ yaml }),
  });
}

export function triggerWorkflow(id: string, inputs: Record<string, unknown>) {
  return request<ExecutionDetail>(`/api/workflows/${encodeURIComponent(id)}/trigger`, {
    method: "POST",
    body: JSON.stringify({ inputs }),
  });
}

export function listExecutions(workflowId?: string) {
  const query = workflowId ? `?workflowId=${encodeURIComponent(workflowId)}&limit=50` : "?limit=50";
  return request<ExecutionSummary[]>(`/api/executions${query}`);
}

export function getExecution(id: string) {
  return request<ExecutionDetail>(`/api/executions/${id}`);
}

export function listWorkers() {
  return request<WorkerInfo[]>("/api/workers");
}

export function eventsUrl(executionId?: string) {
  return executionId ? `${API_BASE}/api/executions/${executionId}/events` : `${API_BASE}/api/events`;
}
