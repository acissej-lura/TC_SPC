package com.dftp;

import com.dftp.RawOrderRepository;
import com.dftp.RawOrderDocument;
import com.dftp.OrderIngestService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;

@RestController
@RequestMapping("/ingest")
@RequiredArgsConstructor
public class OrderIngestController {

    private final OrderIngestService ingestService;

    @PostMapping("/mq")
    public RawOrderDocument ingestFromMq(
            @RequestParam String payload,
            @RequestParam(defaultValue = "JSON") String payloadType
    ) {
        return ingestService.ingestFromMq(payload, payloadType);
    }

    @PostMapping(value = "/sftp", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public RawOrderDocument ingestFile(@RequestPart("file") MultipartFile file) throws Exception {
        return ingestService.ingestFile(file);
    }
}
