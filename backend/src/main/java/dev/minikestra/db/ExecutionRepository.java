package dev.minikestra.db;

import dev.minikestra.domain.ExecutionStatus;
import dev.minikestra.domain.TriggerType;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

@Repository
public class ExecutionRepository {

    public record ExecutionRow(
            UUID id,
            String workflowId,
            ExecutionStatus status,
            TriggerType triggerType,
            String inputsJson,
            Instant createdAt,
            Instant startedAt,
            Instant finishedAt
    ) {}

    private static final String COLUMNS = """
            id, workflow_id, status, trigger_type, inputs::text AS inputs, created_at, started_at, finished_at
            """;

    private static final RowMapper<ExecutionRow> ROW = (rs, rowNum) -> new ExecutionRow(
            rs.getObject("id", UUID.class),
            rs.getString("workflow_id"),
            ExecutionStatus.valueOf(rs.getString("status")),
            TriggerType.valueOf(rs.getString("trigger_type")),
            rs.getString("inputs"),
            SqlTime.instant(rs, "created_at"),
            SqlTime.instant(rs, "started_at"),
            SqlTime.instant(rs, "finished_at"));

    private final JdbcTemplate jdbc;

    public ExecutionRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(UUID id, String workflowId, TriggerType triggerType, String inputsJson) {
        jdbc.update(
                """
                INSERT INTO executions (id, workflow_id, status, trigger_type, inputs)
                VALUES (?, ?, 'CREATED', ?, ?)
                """,
                id, workflowId, triggerType.name(), Json.jsonb(inputsJson));
    }

    public Optional<ExecutionRow> find(UUID id) {
        List<ExecutionRow> rows = jdbc.query("SELECT " + COLUMNS + " FROM executions WHERE id = ?", ROW, id);
        return rows.stream().findFirst();
    }

    public List<ExecutionRow> list(String workflowId, int limit) {
        if (workflowId == null || workflowId.isBlank()) {
            return jdbc.query(
                    "SELECT " + COLUMNS + " FROM executions ORDER BY created_at DESC LIMIT ?",
                    ROW,
                    limit);
        }
        return jdbc.query(
                "SELECT " + COLUMNS + " FROM executions WHERE workflow_id = ? ORDER BY created_at DESC LIMIT ?",
                ROW,
                workflowId,
                limit);
    }

    public void lockForUpdate(UUID id) {
        jdbc.queryForObject(
                "SELECT id FROM executions WHERE id = ? FOR UPDATE",
                UUID.class,
                id);
    }

    public void updateStatus(UUID id, ExecutionStatus status) {
        boolean terminal = status == ExecutionStatus.SUCCESS || status == ExecutionStatus.FAILED;
        boolean started = status == ExecutionStatus.RUNNING || status == ExecutionStatus.RETRYING || terminal;
        jdbc.update(
                """
                UPDATE executions
                SET status = ?,
                    started_at = CASE WHEN ? THEN COALESCE(started_at, now()) ELSE started_at END,
                    finished_at = CASE WHEN ? THEN COALESCE(finished_at, now()) ELSE NULL END
                WHERE id = ?
                """,
                status.name(), started, terminal, id);
    }
}
