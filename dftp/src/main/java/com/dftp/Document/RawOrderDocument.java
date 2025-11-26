package com.dftp.Document;

import java.time.Instant;

import org.bson.types.Binary;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Document(collection = "raw_orders")
public class RawOrderDocument {

    @Id
    private String id;

    private String docId;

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

}
