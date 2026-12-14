package dev.minikestra.worker;

import dev.minikestra.config.AppProperties;
import dev.minikestra.config.WorkerIdentity;
import dev.minikestra.execution.ClaimedTask;
import dev.minikestra.execution.ExecutionService;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

@Component
public class WorkerLoop implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(WorkerLoop.class);

    private final AppProperties properties;
    private final WorkerIdentity identity;
    private final ExecutionService executions;
    private final TaskRunner runner;
    private final InFlight inFlight;
    private final HeartbeatReporter heartbeats;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile Thread thread;
    private ExecutorService pool;

    public WorkerLoop(
            AppProperties properties,
            WorkerIdentity identity,
            ExecutionService executions,
            TaskRunner runner,
            InFlight inFlight,
            HeartbeatReporter heartbeats
    ) {
        this.properties = properties;
        this.identity = identity;
        this.executions = executions;
        this.runner = runner;
        this.inFlight = inFlight;
        this.heartbeats = heartbeats;
    }

    @Override
    public void start() {
        if (!properties.runsWorker() || !running.compareAndSet(false, true)) {
            return;
        }
        int concurrency = Math.max(1, properties.worker().concurrency());
        pool = Executors.newFixedThreadPool(concurrency, Thread.ofPlatform().name("task-", 1).factory());
        heartbeats.beat();
        thread = Thread.ofPlatform().name("worker-loop").start(this::loop);
        log.info("worker {} polling with concurrency {}", identity.id(), concurrency);
    }

    private void loop() {
        Duration poll = properties.worker().pollInterval();
        long sleepMs = poll == null ? 250 : Math.max(50, poll.toMillis());
        int concurrency = Math.max(1, properties.worker().concurrency());
        while (running.get()) {
            try {
                int slots = concurrency - inFlight.size();
                int claimed = 0;
                for (int i = 0; i < slots; i++) {
                    Optional<ClaimedTask> task = executions.claim(identity.id());
                    if (task.isEmpty()) {
                        break;
                    }
                    claimed++;
                    ClaimedTask claimedTask = task.get();
                    inFlight.add(claimedTask.id(), claimedTask.attempt());
                    heartbeats.beat();
                    pool.submit(() -> {
                        try {
                            runner.run(claimedTask);
                        } finally {
                            inFlight.remove(claimedTask.id(), claimedTask.attempt());
                            heartbeats.beat();
                        }
                    });
                }
                if (claimed == 0) {
                    Thread.sleep(sleepMs);
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException exception) {
                log.error("worker loop error", exception);
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        if (thread != null) {
            thread.interrupt();
        }
        if (pool != null) {
            pool.shutdownNow();
            try {
                pool.awaitTermination(8, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        executions.requeueShutdown(identity.id());
        log.info("worker {} stopped", identity.id());
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }
}
