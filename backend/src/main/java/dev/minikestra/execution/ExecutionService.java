package dev.minikestra.execution;

import dev.minikestra.db.ExecutionRepository;
import dev.minikestra.db.ExecutionRepository.ExecutionRow;
import dev.minikestra.db.Json;
import dev.minikestra.db.LogRepository;
import dev.minikestra.db.LogRepository.LogRow;
import dev.minikestra.db.TaskRunRepository;
import dev.minikestra.db.TaskRunRepository.Released;
import dev.minikestra.db.TaskRunRepository.TaskRow;
import dev.minikestra.db.WorkflowRepository;
import dev.minikestra.domain.Dag;
import dev.minikestra.domain.DagAdvance;
import dev.minikestra.domain.ExecutionStateMachine;
import dev.minikestra.domain.ExecutionStatus;
import dev.minikestra.domain.InputResolver;
import dev.minikestra.domain.RetryPlanner;
import dev.minikestra.domain.StoredTask;
import dev.minikestra.domain.TaskDefinition;
import dev.minikestra.domain.TaskNode;
import dev.minikestra.domain.TaskStatus;
import dev.minikestra.domain.TriggerType;
import dev.minikestra.domain.WorkflowDefinition;
import dev.minikestra.error.NotFoundException;
import dev.minikestra.execution.ExecutionViews.ExecutionDetail;
import dev.minikestra.execution.ExecutionViews.ExecutionSummary;
import dev.minikestra.execution.ExecutionViews.LogLine;
import dev.minikestra.execution.ExecutionViews.TaskView;
import dev.minikestra.parse.WorkflowParser;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ExecutionService {

    private static final Logger log = LoggerFactory.getLogger(ExecutionService.class);

    private final WorkflowRepository workflows;
    private final ExecutionRepository executions;
    private final TaskRunRepository taskRuns;
    private final LogRepository logs;
    private final WorkflowParser parser;
    private final Json json;
    private final RetryPlanner retryPlanner;

    public ExecutionService(
            WorkflowRepository workflows,
            ExecutionRepository executions,
            TaskRunRepository taskRuns,
            LogRepository logs,
            WorkflowParser parser,
            Json json,
            RetryPlanner retryPlanner
    ) {
        this.workflows = workflows;
        this.executions = executions;
        this.taskRuns = taskRuns;
        this.logs = logs;
        this.parser = parser;
        this.json = json;
        this.retryPlanner = retryPlanner;
    }

    @Transactional
    public ExecutionDetail trigger(String workflowId, Map<String, Object> inputs, TriggerType triggerType) {
        var workflow = workflows.find(workflowId)
                .orElseThrow(() -> new NotFoundException("Workflow '" + workflowId + "' was not found"));
        WorkflowDefinition definition = parser.parse(workflow.yaml());
        Map<String, Object> resolved = InputResolver.resolve(definition.inputs(), inputs);
        UUID executionId = UUID.randomUUID();
        executions.insert(executionId, workflowId, triggerType, json.write(resolved));
        int position = 0;
        for (TaskDefinition task : definition.tasks()) {
            taskRuns.insert(UUID.randomUUID(), executionId, task, json.write(StoredTask.from(task)), position++);
            for (String dependency : task.dependsOn()) {
                taskRuns.insertDependency(executionId, task.id(), dependency);
            }
        }
        return get(executionId);
    }

    @Transactional(readOnly = true)
    public ExecutionDetail get(UUID id) {
        ExecutionRow execution = executions.find(id)
                .orElseThrow(() -> new NotFoundException("Execution " + id + " was not found"));
        return toDetail(execution, true);
    }

    @Transactional(readOnly = true)
    public List<ExecutionSummary> list(String workflowId, int limit) {
        return executions.list(workflowId, limit).stream().map(this::toSummary).toList();
    }

    @Transactional
    public Optional<ClaimedTask> claim(String workerId) {
        Optional<ClaimedTask> claimed = taskRuns.claim(workerId);
        claimed.ifPresent(task -> {
            logs.append(task.executionId(), task.id(), "SYSTEM",
                    "attempt " + task.attempt() + " claimed by " + workerId);
            rollup(task.executionId());
        });
        return claimed;
    }

    @Transactional
    public boolean succeed(ClaimedTask task, Map<String, Object> outputs) {
        boolean updated = taskRuns.finish(
                task.id(),
                task.workerId(),
                task.attempt(),
                TaskStatus.SUCCESS,
                json.write(outputs == null ? Map.of() : outputs),
                null,
                null,
                Instant.now());
        if (!updated) {
            log.info("discarded success for {} because worker {} no longer owns it", task.taskId(), task.workerId());
            return false;
        }
        logs.append(task.executionId(), task.id(), "SYSTEM", "attempt " + task.attempt() + " succeeded");
        rollup(task.executionId());
        return true;
    }

    @Transactional
    public boolean fail(ClaimedTask task, String error, boolean retryable) {
        String message = truncate(error == null ? "task failed" : error);
        StoredTask spec = json.read(task.specJson(), StoredTask.class);
        Duration delay = retryable ? retryPlanner.delayAfter(spec.retrySpec(), task.attempt()) : null;
        TaskStatus status = delay == null ? TaskStatus.FAILED : TaskStatus.RETRYING;
        Instant nextAttempt = delay == null ? null : Instant.now().plus(delay);
        Instant finished = status == TaskStatus.FAILED ? Instant.now() : null;
        boolean updated = taskRuns.finish(
                task.id(),
                task.workerId(),
                task.attempt(),
                status,
                null,
                message,
                nextAttempt,
                finished);
        if (!updated) {
            log.info("discarded failure for {} because worker {} no longer owns it", task.taskId(), task.workerId());
            return false;
        }
        String detail = delay == null
                ? "attempt " + task.attempt() + " failed: " + message
                : "attempt " + task.attempt() + " failed: " + message + "; retrying in " + delay.toMillis() + "ms";
        logs.append(task.executionId(), task.id(), "SYSTEM", detail);
        if (status == TaskStatus.FAILED) {
            applySkips(task.executionId());
        }
        rollup(task.executionId());
        return true;
    }

    @Transactional
    public boolean recoverStale(TaskRow stale, Instant cutoff) {
        StoredTask spec;
        try {
            spec = json.read(stale.specJson(), StoredTask.class);
        } catch (RuntimeException exception) {
            spec = null;
        }
        Duration delay = spec == null ? null : retryPlanner.delayAfter(spec.retrySpec(), stale.attempt());
        TaskStatus status = delay == null ? TaskStatus.FAILED : TaskStatus.RETRYING;
        Instant nextAttempt = delay == null ? null : Instant.now().plus(delay);
        Instant finished = status == TaskStatus.FAILED ? Instant.now() : null;
        String error = spec == null ? "Worker heartbeat expired and the task spec is unreadable" : "Worker heartbeat expired";
        boolean updated = taskRuns.markStale(
                stale.id(),
                stale.workerId(),
                stale.attempt(),
                status,
                error,
                nextAttempt,
                finished,
                cutoff);
        if (!updated) {
            return false;
        }
        String detail = delay == null
                ? error + "; attempts exhausted"
                : error + "; retrying in " + delay.toMillis() + "ms";
        logs.append(stale.executionId(), stale.id(), "SYSTEM", detail);
        if (status == TaskStatus.FAILED) {
            applySkips(stale.executionId());
        }
        rollup(stale.executionId());
        return true;
    }

    @Transactional
    public void requeueShutdown(String workerId) {
        for (Released released : taskRuns.releaseWorker(workerId)) {
            logs.append(released.executionId(), released.id(), "SYSTEM",
                    "requeued after worker " + workerId + " shut down");
            rollup(released.executionId());
        }
    }

    private void applySkips(UUID executionId) {
        List<TaskRow> tasks = taskRuns.list(executionId);
        if (tasks.isEmpty()) {
            return;
        }
        Dag dag = dagOf(executionId, tasks);
        Map<String, TaskStatus> status = new LinkedHashMap<>();
        Map<String, TaskRow> byTaskId = new LinkedHashMap<>();
        for (TaskRow task : tasks) {
            status.put(task.taskId(), task.status());
            byTaskId.put(task.taskId(), task);
        }
        for (String taskId : DagAdvance.toSkip(dag, status)) {
            if (taskRuns.markSkipped(executionId, taskId)) {
                TaskRow row = byTaskId.get(taskId);
                logs.append(executionId, row.id(), "SYSTEM", "skipped because an upstream task failed");
            }
        }
    }

    private void rollup(UUID executionId) {
        executions.lockForUpdate(executionId);

        List<TaskStatus> statuses = taskRuns.list(executionId).stream().map(TaskRow::status).toList();
        ExecutionStatus next = ExecutionStateMachine.derive(statuses);
        executions.updateStatus(executionId, next);
    }

    private Dag dagOf(UUID executionId, List<TaskRow> tasks) {
        Map<String, List<String>> dependencies = taskRuns.dependencies(executionId);
        List<TaskNode> nodes = new ArrayList<>();
        for (TaskRow task : tasks) {
            List<String> dependsOn = List.copyOf(dependencies.getOrDefault(task.taskId(), List.of()));
            nodes.add(new TaskNode() {
                @Override
                public String id() {
                    return task.taskId();
                }

                @Override
                public List<String> dependsOn() {
                    return dependsOn;
                }
            });
        }
        return Dag.of(nodes);
    }

    private ExecutionDetail toDetail(ExecutionRow execution, boolean withLogs) {
        Map<String, List<String>> dependencies = taskRuns.dependencies(execution.id());
        Map<UUID, List<LogLine>> logsByTask = new LinkedHashMap<>();
        if (withLogs) {
            for (LogRow line : logs.listForExecution(execution.id())) {
                logsByTask.computeIfAbsent(line.taskRunId(), key -> new ArrayList<>())
                        .add(new LogLine(line.id(), line.stream(), line.message(), line.createdAt()));
            }
        }
        List<TaskView> tasks = taskRuns.list(execution.id()).stream()
                .map(task -> new TaskView(
                        task.id(),
                        task.taskId(),
                        task.type(),
                        task.status(),
                        task.attempt(),
                        task.maxAttempts(),
                        task.workerId(),
                        task.error(),
                        json.map(task.outputsJson()),
                        List.copyOf(dependencies.getOrDefault(task.taskId(), List.of())),
                        logsByTask.getOrDefault(task.id(), List.of()),
                        task.startedAt(),
                        task.finishedAt(),
                        task.nextAttemptAt()))
                .toList();
        return new ExecutionDetail(
                execution.id(),
                execution.workflowId(),
                execution.status(),
                execution.triggerType(),
                json.map(execution.inputsJson()),
                execution.createdAt(),
                execution.startedAt(),
                execution.finishedAt(),
                tasks);
    }

    private ExecutionSummary toSummary(ExecutionRow execution) {
        return new ExecutionSummary(
                execution.id(),
                execution.workflowId(),
                execution.status(),
                execution.triggerType(),
                json.map(execution.inputsJson()),
                execution.createdAt(),
                execution.startedAt(),
                execution.finishedAt());
    }

    private static String truncate(String message) {
        if (message.length() <= 4000) {
            return message;
        }
        return message.substring(0, 4000);
    }
}
