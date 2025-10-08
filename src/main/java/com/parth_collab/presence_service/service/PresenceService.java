package com.parth_collab.presence_service.service;

import com.parth_collab.presence_service.model.PresenceEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Service
public class PresenceService {

    private final Map<String, Sinks.Many<PresenceEvent>> presenceStreams = new ConcurrentHashMap<>();

    public void publishEvent(PresenceEvent event) {
        log.info("Presence event [{}] for doc {} by {}", event.getType(), event.getDocumentId(), event.getUserId());
        Sinks.Many<PresenceEvent> sink = presenceStreams
                .computeIfAbsent(event.getDocumentId(),
                        id -> Sinks.many().multicast().onBackpressureBuffer());
        sink.tryEmitNext(event);
    }

    public Flux<PresenceEvent> subscribe(String documentId) {
        Sinks.Many<PresenceEvent> sink = presenceStreams
                .computeIfAbsent(documentId,
                        id -> Sinks.many().multicast().onBackpressureBuffer());
        return sink.asFlux();
    }
}
