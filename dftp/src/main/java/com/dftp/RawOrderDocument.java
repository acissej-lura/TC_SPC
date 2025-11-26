package com.dftp;

import lombok.*;
import org.bson.types.Binary;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Document(collection = "raw_orders")
public class RawOrderDocument {

    @Id
    private String id;

    private String source;

    private String payloadType;

    private String rawPayload;

    private Binary fileData;

    private String filename;
    private long fileSize;
    private String checksum;

    private IngestMetadata ingest;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class IngestMetadata {
        private Instant receivedAt;
        private String ingestedBy;
    }

    @Builder.Default
    private List<OutboxEvent> outbox = new ArrayList<>();

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OutboxEvent {
        private String eventId;
        private String eventType;
        private String status;
        private Instant createdAt;
    }
}
