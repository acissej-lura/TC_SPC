package com.dftp.Service;

import java.security.MessageDigest;
import java.time.Instant;
import java.util.UUID;

import org.bson.types.Binary;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.multipart.MultipartFile;

import com.dftp.Document.OutboxEventDocument;
import com.dftp.Document.RawOrderDocument;
import com.dftp.Repository.OutboxEventRepository;
import com.dftp.Repository.RawOrderRepository;

import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class OrderIngestService {

    private final RawOrderRepository rawOrderRepository;
    private final OutboxEventRepository outboxRepository;

    @Transactional
    public RawOrderDocument ingestFromMq(String payload, String payloadType) {

        String checksum = generateChecksum(payload.getBytes());
        checkDuplicate(checksum);

        RawOrderDocument doc = buildRawOrderDocument(
                "MQ",
                payloadType,
                payload,
                null,
                null,
                0,
                checksum
        );

        RawOrderDocument saved = rawOrderRepository.save(doc);

        createOutboxEvent(saved);

        return saved;
    }

    @Transactional
    public RawOrderDocument ingestFile(MultipartFile file) throws Exception {

        byte[] fileBytes = file.getBytes();
        String checksum = generateChecksum(fileBytes);
        checkDuplicate(checksum);

        RawOrderDocument doc = buildRawOrderDocument(
                "SFTP",
                detectFileType(file.getOriginalFilename()),
                null,
                fileBytes,
                file.getOriginalFilename(),
                file.getSize(),
                checksum
        );

        RawOrderDocument saved = rawOrderRepository.save(doc);

        createOutboxEvent(saved);

        return saved;
    }

    private RawOrderDocument buildRawOrderDocument(
            String source,
            String payloadType,
            String rawPayload,
            byte[] fileBytes,
            String filename,
            long fileSize,
            String checksum
    ) {

        return RawOrderDocument.builder()
                .id(UUID.randomUUID().toString())
                .docId("DOC-" + UUID.randomUUID())
                .source(source)
                .payloadType(payloadType)
                .rawPayload(rawPayload)
                .fileData(fileBytes != null ? new Binary(fileBytes) : null)
                .filename(filename)
                .fileSize(fileSize)
                .checksum(checksum)
                .ingest(RawOrderDocument.IngestMetadata.builder()
                        .receivedAt(Instant.now())
                        .ingestedBy("order-ingest-ms")
                        .build()
                )
                .build();
    }

    private void createOutboxEvent(RawOrderDocument saved) {

        OutboxEventDocument evt = OutboxEventDocument.builder()
                .eventId(UUID.randomUUID().toString())
                .rawOrderId(saved.getId())
                .eventType("OrderReceivedEvent")
                .payload(saved.getRawPayload())  
                .status("NEW")
                .createdAt(Instant.now())
                .build();

        outboxRepository.save(evt);
    }

    private void checkDuplicate(String checksum) {
        rawOrderRepository.findByChecksum(checksum)
                .ifPresent(existing -> {
                    throw new RuntimeException("Duplicate file/data detected. Checksum already exists.");
                });
    }

    private String generateChecksum(byte[] bytes) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(bytes);
            StringBuilder hexString = new StringBuilder();

            for (byte b : hash) {
                hexString.append(String.format("%02x", b));
            }
            return hexString.toString();

        } catch (Exception e) {
            throw new RuntimeException("Failed to generate checksum", e);
        }
    }

    private String detectFileType(String filename) {
        if (filename == null) return "UNKNOWN";

        String lower = filename.toLowerCase();

        if (lower.endsWith(".csv")) return "CSV_FILE";
        if (lower.endsWith(".json")) return "JSON_FILE";
        if (lower.endsWith(".xml")) return "XML_FILE";

        return "FILE";
    }
}

