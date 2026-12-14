package dev.minikestra.worker;

import dev.minikestra.config.AppProperties;
import dev.minikestra.config.WorkerIdentity;
import dev.minikestra.db.TaskRunRepository;
import dev.minikestra.db.TaskRunRepository.TaskAttempt;
import dev.minikestra.db.WorkerRepository;
import dev.minikestra.worker.InFlight.InFlightTask;
import java.util.Set;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class HeartbeatReporter {

    private final AppProperties properties;
    private final WorkerIdentity identity;
    private final InFlight inFlight;
    private final TaskRunRepository taskRuns;
    private final WorkerRepository workers;

    public HeartbeatReporter(
            AppProperties properties,
            WorkerIdentity identity,
            InFlight inFlight,
            TaskRunRepository taskRuns,
            WorkerRepository workers
    ) {
        this.properties = properties;
        this.identity = identity;
        this.inFlight = inFlight;
        this.taskRuns = taskRuns;
        this.workers = workers;
    }

    @Scheduled(fixedDelayString = "${minikestra.worker.heartbeat-interval:3s}")
    public void beat() {
        if (!properties.runsWorker()) {
            return;
        }
        Set<InFlightTask> tasks = inFlight.snapshot();
        taskRuns.heartbeat(
                tasks.stream()
                        .map(task -> new TaskAttempt(task.taskRunId(), task.attempt()))
                        .toList(),
                identity.id());
        workers.upsert(identity.id(), properties.worker().concurrency(), tasks.size());
    }
}
