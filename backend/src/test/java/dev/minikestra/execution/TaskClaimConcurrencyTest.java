package dev.minikestra.execution;

import static org.assertj.core.api.Assertions.assertThat;

import dev.minikestra.db.TaskRunRepository;
import dev.minikestra.db.TaskRunRepository.TaskAttempt;
import dev.minikestra.db.TaskRunRepository.TaskRow;
import dev.minikestra.domain.ExecutionStatus;
import dev.minikestra.domain.TaskStatus;
import dev.minikestra.domain.TriggerType;
import dev.minikestra.execution.ExecutionViews.ExecutionDetail;
import dev.minikestra.execution.ExecutionViews.TaskView;
import dev.minikestra.workflow.WorkflowService;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@ActiveProfiles("test")
@Testcontainers
class TaskClaimConcurrencyTest {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private WorkflowService workflows;

    @Autowired
    private ExecutionService executions;

    @Autowired
    private TaskRunRepository taskRuns;

    @BeforeEach
    void clean() {
        jdbc.update("DELETE FROM workflows");
        jdbc.update("DELETE FROM workers");
    }

    @Test
    void twoWorkersDoNotClaimTheSameTask() throws Exception {
        workflows.create("""
                id: single-claim
                tasks:
                  - id: only
                    type: log
                    message: hello
                """);
        executions.trigger("single-claim", Map.of(), TriggerType.MANUAL);

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(2);
        List<UUID> claimed = new CopyOnWriteArrayList<>();
        for (String worker : List.of("worker-a", "worker-b")) {
            Thread.ofPlatform().start(() -> {
                ready.countDown();
                try {
                    start.await();
                    executions.claim(worker).ifPresent(task -> claimed.add(task.id()));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
        }

        assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
        start.countDown();
        assertThat(done.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(claimed).hasSize(1);
        Integer running = jdbc.queryForObject(
                "SELECT count(*) FROM task_runs WHERE status = 'RUNNING'", Integer.class);
        assertThat(running).isEqualTo(1);
        Integer attempt = jdbc.queryForObject("SELECT attempt FROM task_runs", Integer.class);
        assertThat(attempt).isEqualTo(1);
    }

    @Test
    void dependencyGateReleasesTheNextTaskOnlyAfterSuccess() {
        workflows.create("""
                id: gate
                tasks:
                  - id: first
                    type: log
                    message: one
                  - id: second
                    type: log
                    message: two
                    dependsOn: [first]
                """);
        ExecutionDetail execution = executions.trigger("gate", Map.of(), TriggerType.MANUAL);

        ClaimedTask first = executions.claim("worker-a").orElseThrow();
        assertThat(first.taskId()).isEqualTo("first");
        assertThat(executions.claim("worker-b")).isEmpty();

        assertThat(executions.succeed(first, Map.of("output", "one"))).isTrue();
        ClaimedTask second = executions.claim("worker-b").orElseThrow();
        assertThat(second.taskId()).isEqualTo("second");

        ExecutionDetail running = executions.get(execution.id());
        assertThat(running.status()).isEqualTo(ExecutionStatus.RUNNING);
        assertThat(status(running, "first")).isEqualTo(TaskStatus.SUCCESS);
    }

    @Test
    void parallelRootsAreClaimedIndependentlyAndTheJoinWaits() {
        workflows.create("""
                id: fan
                tasks:
                  - id: left
                    type: log
                    message: L
                  - id: right
                    type: log
                    message: R
                  - id: join
                    type: log
                    message: J
                    dependsOn: [left, right]
                """);
        executions.trigger("fan", Map.of(), TriggerType.MANUAL);

        ClaimedTask one = executions.claim("worker-a").orElseThrow();
        ClaimedTask two = executions.claim("worker-b").orElseThrow();
        assertThat(Set.of(one.taskId(), two.taskId())).containsExactlyInAnyOrder("left", "right");
        assertThat(one.id()).isNotEqualTo(two.id());
        assertThat(executions.claim("worker-c")).isEmpty();

        executions.succeed(one, Map.of("output", one.taskId()));
        assertThat(executions.claim("worker-c")).isEmpty();
        executions.succeed(two, Map.of("output", two.taskId()));

        ClaimedTask join = executions.claim("worker-a").orElseThrow();
        assertThat(join.taskId()).isEqualTo("join");
    }

    @Test
    void terminalFailureSkipsDescendants() {
        workflows.create("""
                id: fail-fast
                tasks:
                  - id: boom
                    type: log
                    message: x
                  - id: after
                    type: log
                    message: y
                    dependsOn: [boom]
                """);
        ExecutionDetail execution = executions.trigger("fail-fast", Map.of(), TriggerType.MANUAL);
        ClaimedTask boom = executions.claim("worker-a").orElseThrow();

        assertThat(executions.fail(boom, "boom", false)).isTrue();

        ExecutionDetail failed = executions.get(execution.id());
        assertThat(failed.status()).isEqualTo(ExecutionStatus.FAILED);
        assertThat(status(failed, "boom")).isEqualTo(TaskStatus.FAILED);
        assertThat(status(failed, "after")).isEqualTo(TaskStatus.SKIPPED);
        assertThat(executions.claim("worker-b")).isEmpty();
    }

    @Test
    void retryWaitsForBackoffThenBecomesClaimable() {
        workflows.create("""
                id: retry-me
                tasks:
                  - id: flaky
                    type: shell
                    command: echo hi
                    retry:
                      maxAttempts: 3
                      delay: 5m
                      multiplier: 1
                      maxDelay: 5m
                """);
        ExecutionDetail execution = executions.trigger("retry-me", Map.of(), TriggerType.MANUAL);
        ClaimedTask first = executions.claim("worker-a").orElseThrow();
        assertThat(executions.fail(first, "transient", true)).isTrue();

        ExecutionDetail waiting = executions.get(execution.id());
        assertThat(waiting.status()).isEqualTo(ExecutionStatus.RETRYING);
        assertThat(status(waiting, "flaky")).isEqualTo(TaskStatus.RETRYING);
        assertThat(executions.claim("worker-b")).isEmpty();

        jdbc.update("UPDATE task_runs SET next_attempt_at = now() WHERE task_id = 'flaky'");
        ClaimedTask second = executions.claim("worker-b").orElseThrow();
        assertThat(second.taskId()).isEqualTo("flaky");
        assertThat(second.attempt()).isEqualTo(2);
    }

    @Test
    void heartbeatUpdatesOnlyForOwningWorker() {
        workflows.create("""
                id: heartbeat-owner
                tasks:
                  - id: work
                    type: delay
                    duration: 5s
                """);
        executions.trigger("heartbeat-owner", Map.of(), TriggerType.MANUAL);
        ClaimedTask claimed = executions.claim("worker-a").orElseThrow();

        Instant pinned = Instant.parse("2026-01-01T00:00:00Z");
        jdbc.update("UPDATE task_runs SET heartbeat_at = ? WHERE id = ?",
                pinned.atOffset(ZoneOffset.UTC), claimed.id());

        taskRuns.heartbeat(List.of(new TaskAttempt(claimed.id(), claimed.attempt())), "worker-b");
        assertThat(heartbeatAt(claimed.id())).isEqualTo(pinned);

        taskRuns.heartbeat(List.of(new TaskAttempt(claimed.id(), claimed.attempt())), "worker-a");
        assertThat(heartbeatAt(claimed.id())).isAfter(pinned);
    }

    @Test
    void staleWorkerCannotRefreshHeartbeatAfterReassignment() {
        workflows.create("""
                id: heartbeat-reassigned
                tasks:
                  - id: work
                    type: delay
                    duration: 5s
                    retry:
                      maxAttempts: 2
                      delay: 0ms
                      multiplier: 1
                      maxDelay: 0ms
                """);
        executions.trigger("heartbeat-reassigned", Map.of(), TriggerType.MANUAL);
        ClaimedTask first = executions.claim("worker-a").orElseThrow();

        Instant staleHeartbeat = Instant.now().minusSeconds(60);
        jdbc.update("UPDATE task_runs SET heartbeat_at = ? WHERE id = ?",
                staleHeartbeat.atOffset(ZoneOffset.UTC), first.id());

        Instant cutoff = Instant.now().minusSeconds(15);
        List<TaskRow> stale = taskRuns.findStale(cutoff);
        assertThat(stale).extracting(TaskRow::id).containsExactly(first.id());
        executions.recoverStale(stale.getFirst(), cutoff);

        jdbc.update("UPDATE task_runs SET next_attempt_at = now() WHERE id = ?", first.id());
        ClaimedTask reassigned = executions.claim("worker-b").orElseThrow();
        assertThat(reassigned.id()).isEqualTo(first.id());
        assertThat(reassigned.attempt()).isEqualTo(2);

        Instant pinned = Instant.parse("2026-01-01T00:00:00Z");
        jdbc.update("UPDATE task_runs SET heartbeat_at = ? WHERE id = ?",
                pinned.atOffset(ZoneOffset.UTC), reassigned.id());

        taskRuns.heartbeat(List.of(new TaskAttempt(first.id(), first.attempt())), "worker-a");
        assertThat(heartbeatAt(reassigned.id())).isEqualTo(pinned);

        taskRuns.heartbeat(List.of(new TaskAttempt(reassigned.id(), reassigned.attempt())), "worker-b");
        assertThat(heartbeatAt(reassigned.id())).isAfter(pinned);
    }

    @Test
    void concurrentTaskCompletionsLeaveExecutionSuccessful() throws Exception {
        workflows.create("""
                id: concurrent-rollup
                tasks:
                  - id: left
                    type: log
                    message: left
                  - id: right
                    type: log
                    message: right
                """);

        for (int iteration = 0; iteration < 20; iteration++) {
            ExecutionDetail execution = executions.trigger("concurrent-rollup", Map.of(), TriggerType.MANUAL);
            ClaimedTask first = executions.claim("worker-a").orElseThrow();
            ClaimedTask second = executions.claim("worker-b").orElseThrow();
            assertThat(Set.of(first.taskId(), second.taskId())).containsExactlyInAnyOrder("left", "right");

            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(2);
            List<Boolean> results = new CopyOnWriteArrayList<>();
            List<Throwable> errors = new CopyOnWriteArrayList<>();

            for (ClaimedTask task : List.of(first, second)) {
                Thread.ofPlatform().start(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        results.add(executions.succeed(task, Map.of("output", task.taskId())));
                    } catch (Throwable error) {
                        if (error instanceof InterruptedException) {
                            Thread.currentThread().interrupt();
                        }
                        errors.add(error);
                    } finally {
                        done.countDown();
                    }
                });
            }

            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            assertThat(done.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(errors).isEmpty();
            assertThat(results).containsExactly(true, true);

            ExecutionDetail completed = executions.get(execution.id());
            assertThat(status(completed, "left")).isEqualTo(TaskStatus.SUCCESS);
            assertThat(status(completed, "right")).isEqualTo(TaskStatus.SUCCESS);
            assertThat(completed.status()).isEqualTo(ExecutionStatus.SUCCESS);
        }
    }

    @Test
    void staleAttemptCannotCompleteReclaimedTask() {
        workflows.create("""
                id: fenced-attempt
                tasks:
                  - id: work
                    type: delay
                    duration: 5s
                    retry:
                      maxAttempts: 2
                      delay: 0ms
                      multiplier: 1
                      maxDelay: 0ms
                """);
        ExecutionDetail execution = executions.trigger("fenced-attempt", Map.of(), TriggerType.MANUAL);
        ClaimedTask firstClaim = executions.claim("worker-a").orElseThrow();
        assertThat(firstClaim.attempt()).isEqualTo(1);

        Instant staleHeartbeat = Instant.now().minusSeconds(60);
        jdbc.update("UPDATE task_runs SET heartbeat_at = ? WHERE id = ?",
                staleHeartbeat.atOffset(ZoneOffset.UTC), firstClaim.id());

        Instant cutoff = Instant.now().minusSeconds(15);
        List<TaskRow> stale = taskRuns.findStale(cutoff);
        assertThat(stale).extracting(TaskRow::id).containsExactly(firstClaim.id());
        executions.recoverStale(stale.getFirst(), cutoff);

        jdbc.update("UPDATE task_runs SET next_attempt_at = now() WHERE id = ?", firstClaim.id());
        ClaimedTask secondClaim = executions.claim("worker-b").orElseThrow();
        assertThat(secondClaim.id()).isEqualTo(firstClaim.id());
        assertThat(secondClaim.attempt()).isEqualTo(2);
        assertThat(secondClaim.workerId()).isEqualTo("worker-b");

        assertThat(executions.succeed(firstClaim, Map.of("output", "stale"))).isFalse();
        assertThat(executions.fail(firstClaim, "stale-error", false)).isFalse();

        ExecutionDetail stillRunning = executions.get(execution.id());
        TaskView task = stillRunning.tasks().getFirst();
        assertThat(stillRunning.status()).isEqualTo(ExecutionStatus.RUNNING);
        assertThat(task.status()).isEqualTo(TaskStatus.RUNNING);
        assertThat(task.attempt()).isEqualTo(secondClaim.attempt());
        assertThat(task.workerId()).isEqualTo("worker-b");
        assertThat(task.outputs()).isNull();
        assertThat(task.error()).isNull();

        assertThat(executions.succeed(secondClaim, Map.of("output", "fresh"))).isTrue();
        ExecutionDetail completed = executions.get(execution.id());
        assertThat(completed.status()).isEqualTo(ExecutionStatus.SUCCESS);
        assertThat(status(completed, "work")).isEqualTo(TaskStatus.SUCCESS);
        assertThat(completed.tasks().getFirst().outputs()).containsEntry("output", "fresh");
    }

    @Test
    void staleAttemptCannotRefreshReclaimedTaskHeartbeat() {
        workflows.create("""
                id: heartbeat-fenced-attempt
                tasks:
                  - id: work
                    type: delay
                    duration: 5s
                    retry:
                      maxAttempts: 2
                      delay: 0ms
                      multiplier: 1
                      maxDelay: 0ms
                """);
        executions.trigger("heartbeat-fenced-attempt", Map.of(), TriggerType.MANUAL);
        ClaimedTask firstClaim = executions.claim("worker-a").orElseThrow();
        assertThat(firstClaim.attempt()).isEqualTo(1);

        Instant staleHeartbeat = Instant.now().minusSeconds(60);
        jdbc.update("UPDATE task_runs SET heartbeat_at = ? WHERE id = ?",
                staleHeartbeat.atOffset(ZoneOffset.UTC), firstClaim.id());

        Instant cutoff = Instant.now().minusSeconds(15);
        List<TaskRow> stale = taskRuns.findStale(cutoff);
        assertThat(stale).extracting(TaskRow::id).containsExactly(firstClaim.id());
        executions.recoverStale(stale.getFirst(), cutoff);

        jdbc.update("UPDATE task_runs SET next_attempt_at = now() WHERE id = ?", firstClaim.id());
        ClaimedTask secondClaim = executions.claim("worker-a").orElseThrow();
        assertThat(secondClaim.id()).isEqualTo(firstClaim.id());
        assertThat(secondClaim.attempt()).isGreaterThan(firstClaim.attempt());

        Instant pinned = Instant.parse("2026-01-01T00:00:00Z");
        jdbc.update("UPDATE task_runs SET heartbeat_at = ? WHERE id = ?",
                pinned.atOffset(ZoneOffset.UTC), secondClaim.id());

        taskRuns.heartbeat(List.of(new TaskAttempt(firstClaim.id(), firstClaim.attempt())), "worker-a");
        assertThat(heartbeatAt(secondClaim.id())).isEqualTo(pinned);

        taskRuns.heartbeat(List.of(new TaskAttempt(secondClaim.id(), secondClaim.attempt())), "worker-a");
        assertThat(heartbeatAt(secondClaim.id())).isAfter(pinned);
    }

    @Test
    void heartbeatPreventsStaleRecovery() {
        workflows.create("""
                id: heartbeat-prevents-recovery
                tasks:
                  - id: first
                    type: delay
                    duration: 5s
                  - id: after
                    type: log
                    message: done
                    dependsOn: [first]
                """);
        ExecutionDetail execution = executions.trigger("heartbeat-prevents-recovery", Map.of(), TriggerType.MANUAL);
        ClaimedTask claimed = executions.claim("worker-a").orElseThrow();

        Instant staleHeartbeat = Instant.now().minusSeconds(60);
        jdbc.update("UPDATE task_runs SET heartbeat_at = ? WHERE id = ?",
                staleHeartbeat.atOffset(ZoneOffset.UTC), claimed.id());

        Instant cutoff = Instant.now().minusSeconds(15);
        List<TaskRow> stale = taskRuns.findStale(cutoff);
        assertThat(stale).extracting(TaskRow::id).containsExactly(claimed.id());

        taskRuns.heartbeat(List.of(new TaskAttempt(claimed.id(), claimed.attempt())), "worker-a");

        assertThat(executions.recoverStale(stale.getFirst(), cutoff)).isFalse();

        ExecutionDetail current = executions.get(execution.id());
        assertThat(current.status()).isEqualTo(ExecutionStatus.RUNNING);
        assertThat(status(current, "after")).isEqualTo(TaskStatus.CREATED);

        TaskView first = current.tasks().stream()
                .filter(task -> task.taskId().equals("first"))
                .findFirst()
                .orElseThrow();
        assertThat(first.status()).isEqualTo(TaskStatus.RUNNING);
        assertThat(first.workerId()).isEqualTo("worker-a");
        assertThat(first.attempt()).isEqualTo(1);
        assertThat(first.error()).isNull();
        assertThat(first.logs())
                .extracting(ExecutionViews.LogLine::message)
                .containsExactly("attempt 1 claimed by worker-a");
    }

    @Test
    void reassignedAttemptCannotBeRecoveredByStaleSnapshot() {
        workflows.create("""
                id: stale-snapshot-recovery
                tasks:
                  - id: work
                    type: delay
                    duration: 5s
                    retry:
                      maxAttempts: 2
                      delay: 0ms
                      multiplier: 1
                      maxDelay: 0ms
                """);
        ExecutionDetail execution = executions.trigger("stale-snapshot-recovery", Map.of(), TriggerType.MANUAL);
        ClaimedTask firstClaim = executions.claim("worker-a").orElseThrow();

        Instant staleHeartbeat = Instant.now().minusSeconds(60);
        jdbc.update("UPDATE task_runs SET heartbeat_at = ? WHERE id = ?",
                staleHeartbeat.atOffset(ZoneOffset.UTC), firstClaim.id());

        Instant cutoff = Instant.now().minusSeconds(15);
        List<TaskRow> stale = taskRuns.findStale(cutoff);
        assertThat(stale).extracting(TaskRow::id).containsExactly(firstClaim.id());
        TaskRow staleSnapshot = stale.getFirst();

        assertThat(executions.recoverStale(staleSnapshot, cutoff)).isTrue();
        jdbc.update("UPDATE task_runs SET next_attempt_at = now() WHERE id = ?", firstClaim.id());

        ClaimedTask secondClaim = executions.claim("worker-a").orElseThrow();
        assertThat(secondClaim.id()).isEqualTo(firstClaim.id());
        assertThat(secondClaim.attempt()).isEqualTo(2);

        int logsBefore = executions.get(execution.id()).tasks().getFirst().logs().size();

        assertThat(executions.recoverStale(staleSnapshot, cutoff)).isFalse();
        assertThat(executions.recoverStale(staleSnapshot, Instant.now().plusSeconds(5))).isFalse();

        ExecutionDetail current = executions.get(execution.id());
        TaskView task = current.tasks().getFirst();
        assertThat(current.status()).isEqualTo(ExecutionStatus.RUNNING);
        assertThat(task.status()).isEqualTo(TaskStatus.RUNNING);
        assertThat(task.workerId()).isEqualTo("worker-a");
        assertThat(task.attempt()).isEqualTo(2);
        assertThat(task.error()).isNull();
        assertThat(task.logs()).hasSize(logsBefore);
    }

    private Instant heartbeatAt(UUID taskRunId) {
        OffsetDateTime timestamp = jdbc.queryForObject(
                "SELECT heartbeat_at FROM task_runs WHERE id = ?",
                OffsetDateTime.class,
                taskRunId);
        return timestamp == null ? null : timestamp.toInstant();
    }

    private static TaskStatus status(ExecutionDetail execution, String taskId) {
        return execution.tasks().stream()
                .filter(task -> task.taskId().equals(taskId))
                .map(TaskView::status)
                .findFirst()
                .orElseThrow();
    }
}
