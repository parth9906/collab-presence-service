package com.parth_collab.presence_service.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.HandlerMapping;
import org.springframework.web.reactive.handler.SimpleUrlHandlerMapping;
import org.springframework.web.reactive.socket.server.support.WebSocketHandlerAdapter;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class WebSocketConfig {

    @Bean
    public HandlerMapping webSocketMapping(com.parth_collab.presence_service.websocket.PresenceWebSocketHandler presenceWebSocketHandler) {
        Map<String, Object> map = new HashMap<>();
        map.put("/ws/presence", presenceWebSocketHandler);

        // priority = 1 ensures this mapping is checked before others
        return new SimpleUrlHandlerMapping(map, 1);
    }

    @Bean
    public WebSocketHandlerAdapter webSocketHandlerAdapter() {
        return new WebSocketHandlerAdapter();
    }
}
