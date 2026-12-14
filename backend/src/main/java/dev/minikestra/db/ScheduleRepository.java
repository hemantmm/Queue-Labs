package dev.minikestra.db;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class ScheduleRepository {

    public record ScheduleRow(String workflowId, String cron, Instant nextFireAt) {}

    private final JdbcTemplate jdbc;

    public ScheduleRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void upsert(String workflowId, String cron, Instant nextFireAt) {
        jdbc.update(
                """
                INSERT INTO schedules (workflow_id, cron, next_fire_at)
                VALUES (?, ?, ?)
                ON CONFLICT (workflow_id) DO UPDATE
                SET cron = EXCLUDED.cron, next_fire_at = EXCLUDED.next_fire_at
                """,
                workflowId, cron, SqlTime.offset(nextFireAt));
    }

    public void delete(String workflowId) {
        jdbc.update("DELETE FROM schedules WHERE workflow_id = ?", workflowId);
    }

    public List<String> dueIds() {
        return jdbc.query(
                """
                SELECT workflow_id FROM schedules
                WHERE next_fire_at <= now()
                ORDER BY next_fire_at
                LIMIT 20
                """,
                (rs, rowNum) -> rs.getString(1));
    }

    /** Locks the schedule row when it is still due. Must run inside a transaction. */
    public Optional<ScheduleRow> lockIfDue(String workflowId) {
        List<ScheduleRow> rows = jdbc.query(
                """
                SELECT workflow_id, cron, next_fire_at
                FROM schedules
                WHERE workflow_id = ? AND next_fire_at <= now()
                FOR UPDATE
                """,
                (rs, rowNum) -> new ScheduleRow(
                        rs.getString("workflow_id"),
                        rs.getString("cron"),
                        SqlTime.instant(rs, "next_fire_at")),
                workflowId);
        return rows.stream().findFirst();
    }

    public void markFired(String workflowId, Instant nextFireAt, Instant firedAt) {
        jdbc.update(
                """
                UPDATE schedules SET next_fire_at = ?, last_fire_at = ? WHERE workflow_id = ?
                """,
                SqlTime.offset(nextFireAt), SqlTime.offset(firedAt), workflowId);
    }
}
