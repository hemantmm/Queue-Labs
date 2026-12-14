package dev.minikestra.worker;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import org.springframework.stereotype.Component;

@Component
public class InFlight {

    public record InFlightTask(UUID taskRunId, int attempt) {}

    private final ConcurrentHashMap<UUID, Integer> tasks = new ConcurrentHashMap<>();

    public void add(UUID id, int attempt) {
        tasks.put(id, attempt);
    }

    public void remove(UUID id, int attempt) {
        tasks.remove(id, attempt);
    }

    public int size() {
        return tasks.size();
    }

    public Set<InFlightTask> snapshot() {
        return tasks.entrySet().stream()
                .map(entry -> new InFlightTask(entry.getKey(), entry.getValue()))
                .collect(Collectors.toUnmodifiableSet());
    }
}
