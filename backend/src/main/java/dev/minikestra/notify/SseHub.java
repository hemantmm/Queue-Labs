package dev.minikestra.notify;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@Component
public class SseHub {

    private final Map<String, CopyOnWriteArrayList<SseEmitter>> emitters = new ConcurrentHashMap<>();
    private final Map<String, ScheduledFuture<?>> pending = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().name("sse-debounce").daemon(true).factory());
    private final ObjectMapper mapper;

    public SseHub(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public SseEmitter subscribe(String topic) {
        SseEmitter emitter = new SseEmitter(86_400_000L);
        emitters.computeIfAbsent(topic, key -> new CopyOnWriteArrayList<>()).add(emitter);
        Runnable remove = () -> remove(topic, emitter);
        emitter.onCompletion(remove);
        emitter.onTimeout(remove);
        emitter.onError(error -> remove.run());
        try {
            emitter.send(SseEmitter.event().comment("connected"));
        } catch (IOException exception) {
            remove.run();
        }
        return emitter;
    }

    public void publish(String payload) {
        if (payload == null || payload.isBlank()) {
            return;
        }
        pending.compute(payload, (key, existing) -> {
            if (existing != null) {
                existing.cancel(false);
            }
            return scheduler.schedule(() -> dispatch(key), 80, TimeUnit.MILLISECONDS);
        });
    }

    public void keepalive() {
        for (var entry : emitters.entrySet()) {
            for (SseEmitter emitter : List.copyOf(entry.getValue())) {
                try {
                    emitter.send(SseEmitter.event().comment("keepalive"));
                } catch (Exception exception) {
                    emitter.complete();
                    entry.getValue().remove(emitter);
                }
            }
        }
    }

    private void dispatch(String payload) {
        pending.remove(payload);
        String json;
        try {
            json = mapper.writeValueAsString(Map.of("channel", payload));
        } catch (IOException exception) {
            return;
        }
        if (payload.startsWith("execution:")) {
            send(payload.substring("execution:".length()), json);
        }
        send("all", json);
    }

    private void send(String topic, String json) {
        CopyOnWriteArrayList<SseEmitter> subscribers = emitters.get(topic);
        if (subscribers == null) {
            return;
        }
        for (SseEmitter emitter : subscribers) {
            try {
                emitter.send(SseEmitter.event().name("change").data(json));
            } catch (Exception exception) {
                emitter.complete();
                subscribers.remove(emitter);
            }
        }
    }

    private void remove(String topic, SseEmitter emitter) {
        CopyOnWriteArrayList<SseEmitter> subscribers = emitters.get(topic);
        if (subscribers != null) {
            subscribers.remove(emitter);
        }
    }
}
