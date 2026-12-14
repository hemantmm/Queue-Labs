export type ExecutionStatus = "CREATED" | "RUNNING" | "SUCCESS" | "FAILED" | "RETRYING";
export type TaskStatus = ExecutionStatus | "SKIPPED";
export type TriggerType = "MANUAL" | "SCHEDULE";

export interface LatestExecution {
  id: string;
  status: ExecutionStatus;
  createdAt: string;
}

export interface WorkflowSummary {
  id: string;
  description: string;
  schedule: string | null;
  taskCount: number;
  createdAt: string;
  updatedAt: string;
  latestExecution: LatestExecution | null;
}

export interface InputField {
  name: string;
  type: "string" | "number" | "boolean";
  required: boolean;
  defaultValue: string | number | boolean | null;
}

export interface TaskField {
  id: string;
  type: string;
  dependsOn: string[];
}

export interface WorkflowDetail {
  id: string;
  description: string;
  yaml: string;
  schedule: string | null;
  taskCount: number;
  inputs: InputField[];
  tasks: TaskField[];
  createdAt: string;
  updatedAt: string;
}

export interface WorkflowPreview {
  id: string;
  description: string;
  schedule: string | null;
  inputs: InputField[];
  tasks: TaskField[];
}

export interface ValidationResult {
  valid: boolean;
  errors: string[];
  workflow: WorkflowPreview | null;
}

export interface ExecutionSummary {
  id: string;
  workflowId: string;
  status: ExecutionStatus;
  triggerType: TriggerType;
  inputs: Record<string, unknown> | null;
  createdAt: string;
  startedAt: string | null;
  finishedAt: string | null;
}

export interface LogLine {
  id: number;
  stream: "STDOUT" | "STDERR" | "SYSTEM";
  message: string;
  createdAt: string;
}

export interface TaskView {
  id: string;
  taskId: string;
  type: string;
  status: TaskStatus;
  attempt: number;
  maxAttempts: number;
  workerId: string | null;
  error: string | null;
  outputs: Record<string, unknown> | null;
  dependsOn: string[];
  logs: LogLine[];
  startedAt: string | null;
  finishedAt: string | null;
  nextAttemptAt: string | null;
}

export interface ExecutionDetail extends ExecutionSummary {
  tasks: TaskView[];
}

export interface WorkerInfo {
  id: string;
  healthy: boolean;
  concurrency: number;
  runningTasks: number;
  lastHeartbeatAt: string;
  startedAt: string;
}
