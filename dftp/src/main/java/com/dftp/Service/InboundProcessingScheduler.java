package com.dftp.Service;


import com.dftp.Service.OrderIngestService;
import lombok.RequiredArgsConstructor;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class InboundProcessingScheduler {

    private final OrderIngestService orderIngestService;

    @Scheduled(fixedDelay = 5000)   // runs every 300ms
    public void pollAndProcess() {
        orderIngestService.processInboundMessages();
    }
}
