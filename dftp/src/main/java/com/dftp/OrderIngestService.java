package com.dftp;

import com.fasterxml.uuid.Generators;
import com.dftp.RawOrderDocument;
import com.dftp.RawOrderRepository;
import lombok.RequiredArgsConstructor;
import org.bson.types.Binary;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

import java.security.MessageDigest;
import java.time.Instant;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class OrderIngestService {

    private final RawOrderRepository repository;

    public RawOrderDocument ingestFromMq(String payload, String payloadType) {

        String checksum = generateChecksum(payload.getBytes());
        checkDuplicate(checksum);

        RawOrderDocument doc = buildDocument(
                "MQ",
                payloadType,
                payload,
                null,
                null,
                0,
                checksum
        );

        return repository.save(doc);
    }

    public RawOrderDocument ingestFile(MultipartFile file) throws Exception {

        byte[] fileBytes = file.getBytes();
        String checksum = generateChecksum(fileBytes);
        checkDuplicate(checksum);

        RawOrderDocument doc = buildDocument(
                "SFTP",
                detectFileType(file.getOriginalFilename()),
                null,
                fileBytes,
                file.getOriginalFilename(),
                file.getSize(),
                checksum
        );

        return repository.save(doc);
    }

    private RawOrderDocument buildDocument(
            String source,
            String payloadType,
            String rawPayload,
            byte[] fileBytes,
            String filename,
            long fileSize,
            String checksum
    ) {

        String docId = UUID.randomUUID().toString();
        String eventId = UUID.randomUUID().toString();

        return RawOrderDocument.builder()
                .id(docId)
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
                .outbox(java.util.List.of(
                        RawOrderDocument.OutboxEvent.builder()
                                .eventId(eventId)
                                .eventType("OrderReceivedEvent")
                                .status("NEW")
                                .createdAt(Instant.now())
                                .build()
                ))
                .build();
    }

    private void checkDuplicate(String checksum) {
        repository.findByChecksum(checksum)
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

        if (lower.endsWith(".csv")) return "CSV";
        if (lower.endsWith(".json")) return "JSON_FILE";
        if (lower.endsWith(".xml")) return "XML_FILE";

        return "FILE";
    }
}
