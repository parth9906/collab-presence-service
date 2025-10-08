package com.parth_collab.presence_service.model;

import lombok.*;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class PresenceEvent {
    private String type; // join, leave, cursor, selection
    private String documentId;
    private String userId;
    private String username;
    private String cursorPosition; // optional (if type == cursor)
    private long timestamp;
}
