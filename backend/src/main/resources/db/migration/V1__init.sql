CREATE TABLE workflows (
    id            TEXT PRIMARY KEY,
    description   TEXT        NOT NULL DEFAULT '',
    yaml          TEXT        NOT NULL,
    schedule_cron TEXT,
    task_count    INT         NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE schedules (
    workflow_id  TEXT PRIMARY KEY REFERENCES workflows (id) ON DELETE CASCADE,
    cron         TEXT        NOT NULL,
    next_fire_at TIMESTAMPTZ NOT NULL,
    last_fire_at TIMESTAMPTZ
);

CREATE INDEX schedules_due_idx ON schedules (next_fire_at);

CREATE TABLE executions (
    id           UUID PRIMARY KEY,
    workflow_id  TEXT        NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
    status       TEXT        NOT NULL,
    trigger_type TEXT        NOT NULL,
    inputs       JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at   TIMESTAMPTZ,
    finished_at  TIMESTAMPTZ,
    CONSTRAINT executions_status_chk CHECK (status IN ('CREATED', 'RUNNING', 'SUCCESS', 'FAILED', 'RETRYING')),
    CONSTRAINT executions_trigger_chk CHECK (trigger_type IN ('MANUAL', 'SCHEDULE'))
);

CREATE INDEX executions_workflow_idx ON executions (workflow_id, created_at DESC);

CREATE TABLE task_runs (
    id              UUID PRIMARY KEY,
    execution_id    UUID        NOT NULL REFERENCES executions (id) ON DELETE CASCADE,
    task_id         TEXT        NOT NULL,
    task_type       TEXT        NOT NULL,
    status          TEXT        NOT NULL,
    attempt         INT         NOT NULL DEFAULT 0,
    max_attempts    INT         NOT NULL DEFAULT 1,
    timeout_ms      BIGINT      NOT NULL,
    worker_id       TEXT,
    heartbeat_at    TIMESTAMPTZ,
    next_attempt_at TIMESTAMPTZ,
    spec            JSONB       NOT NULL,
    outputs         JSONB,
    error           TEXT,
    position        INT         NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at      TIMESTAMPTZ,
    finished_at     TIMESTAMPTZ,
    CONSTRAINT task_runs_status_chk CHECK (status IN ('CREATED', 'RUNNING', 'SUCCESS', 'FAILED', 'RETRYING', 'SKIPPED')),
    CONSTRAINT task_runs_execution_task_uniq UNIQUE (execution_id, task_id)
);

-- Claim scans only tasks that might be runnable. The dependency check lives in the claim statement.
CREATE INDEX task_runs_claim_idx ON task_runs (position)
    WHERE status IN ('CREATED', 'RETRYING');

CREATE INDEX task_runs_heartbeat_idx ON task_runs (heartbeat_at)
    WHERE status = 'RUNNING';

CREATE TABLE task_dependencies (
    execution_id UUID NOT NULL REFERENCES executions (id) ON DELETE CASCADE,
    task_id      TEXT NOT NULL,
    depends_on   TEXT NOT NULL,
    PRIMARY KEY (execution_id, task_id, depends_on)
);

CREATE INDEX task_dependencies_dep_idx ON task_dependencies (execution_id, depends_on);

CREATE TABLE task_logs (
    id           BIGSERIAL PRIMARY KEY,
    execution_id UUID        NOT NULL,
    task_run_id  UUID        NOT NULL REFERENCES task_runs (id) ON DELETE CASCADE,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    stream       TEXT        NOT NULL,
    message      TEXT        NOT NULL,
    CONSTRAINT task_logs_stream_chk CHECK (stream IN ('STDOUT', 'STDERR', 'SYSTEM'))
);

CREATE INDEX task_logs_task_idx ON task_logs (task_run_id, id);

CREATE TABLE workers (
    id                TEXT PRIMARY KEY,
    last_heartbeat_at TIMESTAMPTZ NOT NULL,
    started_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    concurrency       INT         NOT NULL,
    running_tasks     INT         NOT NULL DEFAULT 0
);

CREATE OR REPLACE FUNCTION minikestra_notify() RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    payload text;
BEGIN
    -- Nested so we never touch NEW.status on tables that do not have that column.
    -- PL/pgSQL does not skip missing record fields inside a single boolean expression.
    IF TG_TABLE_NAME = 'task_runs' THEN
        IF TG_OP = 'UPDATE'
           AND NEW.status IS NOT DISTINCT FROM OLD.status
           AND NEW.attempt IS NOT DISTINCT FROM OLD.attempt
           AND NEW.worker_id IS NOT DISTINCT FROM OLD.worker_id
           AND NEW.error IS NOT DISTINCT FROM OLD.error
           AND NEW.outputs IS NOT DISTINCT FROM OLD.outputs
           AND NEW.next_attempt_at IS NOT DISTINCT FROM OLD.next_attempt_at
           AND NEW.finished_at IS NOT DISTINCT FROM OLD.finished_at THEN
            -- Heartbeat-only writes should not wake every dashboard subscriber.
            RETURN NEW;
        END IF;
        payload := 'execution:' || NEW.execution_id::text;
    ELSIF TG_TABLE_NAME = 'task_logs' THEN
        payload := 'execution:' || NEW.execution_id::text;
    ELSIF TG_TABLE_NAME = 'executions' THEN
        payload := 'execution:' || NEW.id::text;
    ELSIF TG_TABLE_NAME = 'workflows' THEN
        payload := 'workflow:' || COALESCE(NEW.id, OLD.id);
    ELSIF TG_TABLE_NAME = 'workers' THEN
        payload := 'workers';
    ELSE
        payload := TG_TABLE_NAME;
    END IF;

    PERFORM pg_notify('minikestra', payload);
    RETURN COALESCE(NEW, OLD);
END;
$$;

CREATE TRIGGER workflows_notify
    AFTER INSERT OR UPDATE OR DELETE ON workflows
    FOR EACH ROW EXECUTE FUNCTION minikestra_notify();

CREATE TRIGGER executions_notify
    AFTER INSERT OR UPDATE ON executions
    FOR EACH ROW EXECUTE FUNCTION minikestra_notify();

CREATE TRIGGER task_runs_notify
    AFTER INSERT OR UPDATE ON task_runs
    FOR EACH ROW EXECUTE FUNCTION minikestra_notify();

CREATE TRIGGER task_logs_notify
    AFTER INSERT ON task_logs
    FOR EACH ROW EXECUTE FUNCTION minikestra_notify();

CREATE TRIGGER workers_notify
    AFTER INSERT OR UPDATE ON workers
    FOR EACH ROW EXECUTE FUNCTION minikestra_notify();
