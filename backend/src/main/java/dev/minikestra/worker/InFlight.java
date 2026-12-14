package dev.minikestra.worker;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Component;

@Component
public class InFlight {

    private final Set<UUID> ids = ConcurrentHashMap.newKeySet();

    public void add(UUID id) {
        ids.add(id);
    }

    public void remove(UUID id) {
        ids.remove(id);
    }

    public int size() {
        return ids.size();
    }

    public Set<UUID> snapshot() {
        return Set.copyOf(ids);
    }
}
