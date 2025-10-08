package com.parth_collab.presence_service.websocket;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.parth_collab.presence_service.model.PresenceEvent;
import com.parth_collab.presence_service.security.JwtAuthFilter;
import com.parth_collab.presence_service.service.PresenceService;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@RequiredArgsConstructor
@Component
public class PresenceWebSocketHandler implements WebSocketHandler {

    private final JwtAuthFilter jwtAuthFilter;
    private final PresenceService presenceService;
    private final ObjectMapper mapper = new ObjectMapper();

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        String token = extractToken(session);
        String documentId = extractDocId(session);

        return jwtAuthFilter.validateTokenAndGetUserId(token)
                .flatMap(userId -> {
                    PresenceEvent join = PresenceEvent.builder()
                            .type("join")
                            .documentId(documentId)
                            .userId(userId)
                            .timestamp(System.currentTimeMillis())
                            .build();
                    presenceService.publishEvent(join);

                    Flux<WebSocketMessage> broadcast = presenceService.subscribe(documentId)
                            .map(this::toJson)
                            .map(session::textMessage);

                    Mono<Void> inbound = session.receive()
                            .map(WebSocketMessage::getPayloadAsText)
                            .map(this::fromJson)
                            .doOnNext(event -> {
                                event.setUserId(userId);
                                event.setDocumentId(documentId);
                                event.setTimestamp(System.currentTimeMillis());
                                presenceService.publishEvent(event);
                            })
                            .then();

                    return session.send(broadcast)
                            .and(inbound)
                            .doFinally(sig -> {
                                PresenceEvent leave = PresenceEvent.builder()
                                        .type("leave")
                                        .documentId(documentId)
                                        .userId(userId)
                                        .timestamp(System.currentTimeMillis())
                                        .build();
                                presenceService.publishEvent(leave);
                            });
                })
                .switchIfEmpty(session.close());
    }

    private String extractToken(WebSocketSession session) {
        String header = session.getHandshakeInfo().getHeaders().getFirst("Authorization");
        if (header != null && header.startsWith("Bearer ")) {
            return header.substring(7);
        }
        return null;
    }

    private String extractDocId(WebSocketSession session) {
        // Expected URI: ws://localhost:8085/ws/presence/{documentId}
        return session.getHandshakeInfo().getUri().getPath().replace("/ws/presence/", "");
    }

    private String toJson(PresenceEvent e) {
        try { return mapper.writeValueAsString(e); }
        catch (Exception ex) { return "{}"; }
    }

    private PresenceEvent fromJson(String json) {
        try { return mapper.readValue(json, PresenceEvent.class); }
        catch (Exception ex) { return new PresenceEvent(); }
    }
}
