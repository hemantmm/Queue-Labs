package dev.minikestra.db;

import dev.minikestra.domain.ExecutionStatus;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

@Repository
public class WorkflowRepository {

    public record WorkflowRow(
            String id,
            String description,
            String yaml,
            String schedule,
            int taskCount,
            Instant createdAt,
            Instant updatedAt
    ) {}

    public record SummaryRow(
            String id,
            String description,
            String schedule,
            int taskCount,
            Instant createdAt,
            Instant updatedAt,
            UUID latestExecutionId,
            ExecutionStatus latestStatus,
            Instant latestCreatedAt
    ) {}

    private static final RowMapper<WorkflowRow> ROW = (rs, rowNum) -> new WorkflowRow(
            rs.getString("id"),
            rs.getString("description"),
            rs.getString("yaml"),
            rs.getString("schedule_cron"),
            rs.getInt("task_count"),
            SqlTime.instant(rs, "created_at"),
            SqlTime.instant(rs, "updated_at"));

    private final JdbcTemplate jdbc;

    public WorkflowRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<WorkflowRow> find(String id) {
        List<WorkflowRow> rows = jdbc.query(
                """
                SELECT id, description, yaml, schedule_cron, task_count, created_at, updated_at
                FROM workflows WHERE id = ?
                """,
                ROW,
                id);
        return rows.stream().findFirst();
    }

    public boolean exists(String id) {
        Integer count = jdbc.queryForObject("SELECT count(*) FROM workflows WHERE id = ?", Integer.class, id);
        return count != null && count > 0;
    }

    public void insert(String id, String description, String yaml, String schedule, int taskCount) {
        jdbc.update(
                """
                INSERT INTO workflows (id, description, yaml, schedule_cron, task_count)
                VALUES (?, ?, ?, ?, ?)
                """,
                id, description, yaml, schedule, taskCount);
    }

    public void update(String id, String description, String yaml, String schedule, int taskCount) {
        jdbc.update(
                """
                UPDATE workflows
                SET description = ?, yaml = ?, schedule_cron = ?, task_count = ?, updated_at = now()
                WHERE id = ?
                """,
                description, yaml, schedule, taskCount, id);
    }

    public int delete(String id) {
        return jdbc.update("DELETE FROM workflows WHERE id = ?", id);
    }

    public List<SummaryRow> list() {
        return jdbc.query(
                """
                SELECT w.id, w.description, w.schedule_cron, w.task_count, w.created_at, w.updated_at,
                       e.id AS execution_id, e.status AS execution_status, e.created_at AS execution_created_at
                FROM workflows w
                LEFT JOIN LATERAL (
                    SELECT id, status, created_at
                    FROM executions
                    WHERE workflow_id = w.id
                    ORDER BY created_at DESC
                    LIMIT 1
                ) e ON true
                ORDER BY w.updated_at DESC
                """,
                (rs, rowNum) -> mapSummary(rs));
    }

    private SummaryRow mapSummary(ResultSet rs) throws SQLException {
        String executionId = rs.getString("execution_id");
        return new SummaryRow(
                rs.getString("id"),
                rs.getString("description"),
                rs.getString("schedule_cron"),
                rs.getInt("task_count"),
                SqlTime.instant(rs, "created_at"),
                SqlTime.instant(rs, "updated_at"),
                executionId == null ? null : UUID.fromString(executionId),
                executionId == null ? null : ExecutionStatus.valueOf(rs.getString("execution_status")),
                executionId == null ? null : SqlTime.instant(rs, "execution_created_at"));
    }
}
