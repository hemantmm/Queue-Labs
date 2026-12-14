package dev.minikestra.db;

import dev.minikestra.domain.TaskDefinition;
import dev.minikestra.domain.TaskStatus;
import dev.minikestra.execution.ClaimedTask;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

@Repository
public class TaskRunRepository {

    /**
     * One statement, so the row lock from SKIP LOCKED is held only for the update itself when this
     * runs in autocommit, and until the surrounding transaction commits otherwise. A second worker
     * skips the locked row instead of waiting, then taking it.
     */
    static final String CLAIM_SQL = """
            WITH next_task AS (
                SELECT t.id
                FROM task_runs t
                WHERE t.status IN ('CREATED', 'RETRYING')
                  AND (t.next_attempt_at IS NULL OR t.next_attempt_at <= now())
                  AND NOT EXISTS (
                      SELECT 1
                      FROM task_dependencies d
                      JOIN task_runs dep
                        ON dep.execution_id = d.execution_id
                       AND dep.task_id = d.depends_on
                      WHERE d.execution_id = t.execution_id
                        AND d.task_id = t.task_id
                        AND dep.status <> 'SUCCESS'
                  )
                ORDER BY t.position, t.task_id
                FOR UPDATE OF t SKIP LOCKED
                LIMIT 1
            )
            UPDATE task_runs
            SET status = 'RUNNING',
                worker_id = ?,
                attempt = task_runs.attempt + 1,
                heartbeat_at = now(),
                started_at = now(),
                finished_at = NULL,
                error = NULL
            FROM next_task
            WHERE task_runs.id = next_task.id
            RETURNING task_runs.id, task_runs.execution_id, task_runs.task_id, task_runs.task_type,
                      task_runs.attempt, task_runs.max_attempts, task_runs.timeout_ms,
                      task_runs.spec::text AS spec
            """;

    private static final String COLUMNS = """
            id, execution_id, task_id, task_type, status, attempt, max_attempts, timeout_ms,
            worker_id, heartbeat_at, next_attempt_at, spec::text AS spec, outputs::text AS outputs,
            error, position, started_at, finished_at
            """;

    private static final RowMapper<TaskRow> ROW = (rs, rowNum) -> map(rs);

    private final JdbcTemplate jdbc;

    public TaskRunRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(UUID id, UUID executionId, TaskDefinition task, String specJson, int position) {
        jdbc.update(
                """
                INSERT INTO task_runs (
                    id, execution_id, task_id, task_type, status, attempt, max_attempts, timeout_ms, spec, position
                ) VALUES (?, ?, ?, ?, 'CREATED', 0, ?, ?, ?, ?)
                """,
                id,
                executionId,
                task.id(),
                task.type().wire(),
                task.retry().maxAttempts(),
                task.timeout().toMillis(),
                Json.jsonb(specJson),
                position);
    }

    public void insertDependency(UUID executionId, String taskId, String dependsOn) {
        jdbc.update(
                """
                INSERT INTO task_dependencies (execution_id, task_id, depends_on) VALUES (?, ?, ?)
                """,
                executionId, taskId, dependsOn);
    }

    public Optional<ClaimedTask> claim(String workerId) {
        List<ClaimedTask> claimed = jdbc.query(
                connection -> {
                    PreparedStatement statement = connection.prepareStatement(CLAIM_SQL);
                    statement.setString(1, workerId);
                    return statement;
                },
                (rs, rowNum) -> new ClaimedTask(
                        rs.getObject("id", UUID.class),
                        rs.getObject("execution_id", UUID.class),
                        rs.getString("task_id"),
                        rs.getString("task_type"),
                        rs.getInt("attempt"),
                        rs.getInt("max_attempts"),
                        rs.getLong("timeout_ms"),
                        workerId,
                        rs.getString("spec")));
        return claimed.stream().findFirst();
    }

    public List<TaskRow> list(UUID executionId) {
        return jdbc.query(
                "SELECT " + COLUMNS + " FROM task_runs WHERE execution_id = ? ORDER BY position, task_id",
                ROW,
                executionId);
    }

    public Map<String, List<String>> dependencies(UUID executionId) {
        Map<String, List<String>> dependencies = new HashMap<>();
        jdbc.query(
                "SELECT task_id, depends_on FROM task_dependencies WHERE execution_id = ?",
                rs -> {
                    dependencies.computeIfAbsent(rs.getString("task_id"), key -> new ArrayList<>())
                            .add(rs.getString("depends_on"));
                },
                executionId);
        return dependencies;
    }

    public boolean finish(
            UUID id,
            String workerId,
            int attempt,
            TaskStatus status,
            String outputsJson,
            String error,
            Instant nextAttemptAt,
            Instant finishedAt
    ) {
        int updated = jdbc.update(connection -> finishStatement(
                connection, id, workerId, attempt, status, outputsJson, error, nextAttemptAt, finishedAt));
        return updated == 1;
    }

    public boolean markSkipped(UUID executionId, String taskId) {
        int updated = jdbc.update(
                """
                UPDATE task_runs
                SET status = 'SKIPPED', finished_at = now(), worker_id = NULL, next_attempt_at = NULL, error = NULL
                WHERE execution_id = ? AND task_id = ? AND status IN ('CREATED', 'RETRYING')
                """,
                executionId, taskId);
        return updated == 1;
    }

    public List<TaskRow> findStale(Instant cutoff) {
        return jdbc.query(
                connection -> {
                    PreparedStatement statement = connection.prepareStatement(
                            "SELECT " + COLUMNS + " FROM task_runs WHERE status = 'RUNNING' AND heartbeat_at < ?");
                    statement.setObject(1, SqlTime.offset(cutoff));
                    return statement;
                },
                ROW);
    }

    public boolean markStale(
            UUID id,
            String workerId,
            int attempt,
            TaskStatus status,
            String error,
            Instant nextAttemptAt,
            Instant finishedAt,
            Instant cutoff
    ) {
        int updated = jdbc.update(connection -> {
            PreparedStatement statement = connection.prepareStatement(
                    """
                    UPDATE task_runs
                    SET status = ?,
                        error = ?,
                        worker_id = NULL,
                        heartbeat_at = NULL,
                        next_attempt_at = ?,
                        finished_at = ?
                    WHERE id = ?
                      AND status = 'RUNNING'
                      AND worker_id = ?
                      AND attempt = ?
                      AND heartbeat_at < ?
                    """);
            statement.setString(1, status.name());
            statement.setString(2, error);
            if (nextAttemptAt == null) {
                statement.setNull(3, Types.TIMESTAMP_WITH_TIMEZONE);
            } else {
                statement.setObject(3, SqlTime.offset(nextAttemptAt));
            }
            if (finishedAt == null) {
                statement.setNull(4, Types.TIMESTAMP_WITH_TIMEZONE);
            } else {
                statement.setObject(4, SqlTime.offset(finishedAt));
            }
            statement.setObject(5, id);
            statement.setString(6, workerId);
            statement.setInt(7, attempt);
            statement.setObject(8, SqlTime.offset(cutoff));
            return statement;
        });
        return updated == 1;
    }

    public record TaskAttempt(UUID id, int attempt) {}

    public void heartbeat(Collection<TaskAttempt> tasks, String workerId) {
        if (tasks.isEmpty() || workerId == null || workerId.isBlank()) {
            return;
        }
        List<TaskAttempt> targets = List.copyOf(tasks);
        UUID[] ids = new UUID[targets.size()];
        Integer[] attempts = new Integer[targets.size()];
        for (int i = 0; i < targets.size(); i++) {
            TaskAttempt target = targets.get(i);
            ids[i] = target.id();
            attempts[i] = target.attempt();
        }
        jdbc.update((Connection connection) -> {
            PreparedStatement statement = connection.prepareStatement(
                    """
                    UPDATE task_runs
                    SET heartbeat_at = now()
                    WHERE status = 'RUNNING'
                      AND worker_id = ?
                      AND (id, attempt) IN (SELECT * FROM unnest(?, ?))
                    """);
            statement.setString(1, workerId);
            statement.setArray(2, connection.createArrayOf("uuid", ids));
            statement.setArray(3, connection.createArrayOf("int4", attempts));
            return statement;
        });
    }

    public record Released(UUID id, UUID executionId, String taskId) {}

    /** Hands in-flight tasks back to the queue without burning the attempt. Used on graceful shutdown. */
    public List<Released> releaseWorker(String workerId) {
        return jdbc.query(
                """
                UPDATE task_runs
                SET status = 'CREATED',
                    attempt = GREATEST(attempt - 1, 0),
                    worker_id = NULL,
                    heartbeat_at = NULL,
                    next_attempt_at = NULL,
                    started_at = NULL,
                    error = NULL
                WHERE worker_id = ? AND status = 'RUNNING'
                RETURNING id, execution_id, task_id
                """,
                (rs, rowNum) -> new Released(
                        rs.getObject("id", UUID.class),
                        rs.getObject("execution_id", UUID.class),
                        rs.getString("task_id")),
                workerId);
    }

    private static PreparedStatement finishStatement(
            Connection connection,
            UUID id,
            String workerId,
            int attempt,
            TaskStatus status,
            String outputsJson,
            String error,
            Instant nextAttemptAt,
            Instant finishedAt
    ) throws SQLException {
        PreparedStatement statement = connection.prepareStatement(
                """
                UPDATE task_runs
                SET status = ?,
                    outputs = ?,
                    error = ?,
                    worker_id = CASE WHEN ? THEN NULL ELSE worker_id END,
                    heartbeat_at = NULL,
                    next_attempt_at = ?,
                    finished_at = ?
                WHERE id = ? AND status = 'RUNNING' AND worker_id = ? AND attempt = ?
                """);
        statement.setString(1, status.name());
        if (outputsJson == null) {
            statement.setNull(2, Types.OTHER);
        } else {
            statement.setObject(2, Json.jsonb(outputsJson));
        }
        if (error == null) {
            statement.setNull(3, Types.VARCHAR);
        } else {
            statement.setString(3, error);
        }
        // A retry is no longer owned. A terminal attempt keeps the worker id so the UI can show who ran it.
        statement.setBoolean(4, status == TaskStatus.RETRYING);
        if (nextAttemptAt == null) {
            statement.setNull(5, Types.TIMESTAMP_WITH_TIMEZONE);
        } else {
            statement.setObject(5, SqlTime.offset(nextAttemptAt));
        }
        if (finishedAt == null) {
            statement.setNull(6, Types.TIMESTAMP_WITH_TIMEZONE);
        } else {
            statement.setObject(6, SqlTime.offset(finishedAt));
        }
        statement.setObject(7, id);
        statement.setString(8, workerId);
        statement.setInt(9, attempt);
        return statement;
    }

    private static TaskRow map(ResultSet rs) throws SQLException {
        return new TaskRow(
                rs.getObject("id", UUID.class),
                rs.getObject("execution_id", UUID.class),
                rs.getString("task_id"),
                rs.getString("task_type"),
                TaskStatus.valueOf(rs.getString("status")),
                rs.getInt("attempt"),
                rs.getInt("max_attempts"),
                rs.getLong("timeout_ms"),
                rs.getString("worker_id"),
                SqlTime.instant(rs, "heartbeat_at"),
                SqlTime.instant(rs, "next_attempt_at"),
                rs.getString("spec"),
                rs.getString("outputs"),
                rs.getString("error"),
                rs.getInt("position"),
                SqlTime.instant(rs, "started_at"),
                SqlTime.instant(rs, "finished_at"));
    }

    public record TaskRow(
            UUID id,
            UUID executionId,
            String taskId,
            String type,
            TaskStatus status,
            int attempt,
            int maxAttempts,
            long timeoutMs,
            String workerId,
            Instant heartbeatAt,
            Instant nextAttemptAt,
            String specJson,
            String outputsJson,
            String error,
            int position,
            Instant startedAt,
            Instant finishedAt
    ) {}
}
