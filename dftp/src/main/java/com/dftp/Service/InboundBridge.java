package com.dftp.Service;

import com.dftp.Service.SafeInboundQueue;
import com.example.main.listener.GenericJmsListener;
import jakarta.jms.TextMessage;
import lombok.RequiredArgsConstructor;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Objects;

/**
 * Bridge that snapshots the external listener's list and pushes clean text payloads
 * into the SafeInboundQueue. DOES NOT mutate the external list (no clear/remove).
 */
@Component
@RequiredArgsConstructor
public class InboundBridge {

    private final GenericJmsListener listenerFromEventMS;
    private final SafeInboundQueue safeQueue;

    /**
     * Index of how many elements we've processed so far from the snapshot view.
     * This is relative to snapshots — if the external list is replaced or truncated,
     * we'll reset this to 0 (safe fallback).
     */
    private volatile int lastProcessedIndex = 0;

    @Scheduled(fixedDelay = 200)
    public void bridgeMessages() {
        // get snapshot (thread-safe array copy)
        Object[] snapshot;
        try {
            snapshot = listenerFromEventMS.getReceivedMessages().toArray();
        } catch (Exception e) {
            // defensive: if getReceivedMessages throws for some reason, log and return
            e.printStackTrace();
            return;
        }

        if (snapshot == null || snapshot.length == 0) {
            // nothing to do
            return;
        }

        // If external list shrank (maybe rotated or cleared by library), reset index
        if (lastProcessedIndex > snapshot.length) {
            lastProcessedIndex = 0;
        }

        // Process new items from snapshot
        for (int i = lastProcessedIndex; i < snapshot.length; i++) {
            Object raw = snapshot[i];
            if (raw == null) continue;

            try {
                // Prefer standard JMS TextMessage
                if (raw instanceof TextMessage textMessage) {
                    String text = textMessage.getText();
                    if (text != null) safeQueue.push(text);
                }
                // ActiveMQ Classic internal message
                else if (raw instanceof ActiveMQTextMessage amqText) {
                    String text = amqText.getText();
                    if (text != null) safeQueue.push(text);
                }
                // Fallback: if it's already a String, push as is
                else if (raw instanceof String s) {
                    safeQueue.push(s);
                }
                // Generic fallback: attempt toString() (last resort)
                else {
                    safeQueue.push(raw.toString());
                }
            } catch (Exception ex) {
                // don't kill the scheduler; log and continue
                ex.printStackTrace();
            }
        }

        // Advance processed index to snapshot length (we consumed snapshot items)
        lastProcessedIndex = snapshot.length;
    }
}
