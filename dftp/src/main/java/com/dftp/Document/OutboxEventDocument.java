package com.dftp.Document;

import java.time.Instant;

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
@Document(collection = "outbox_events")
public class OutboxEventDocument {

    @Id
    private String eventId;

    private String rawOrderId;  

    private String eventType;   
    private String payload;     

    private String status;      
    private Instant createdAt;
    private Instant processedAt;
}
