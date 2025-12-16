package com.ledger.indexer;

import io.aeron.Aeron;
import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.SleepingMillisIdleStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Subscribes to the cluster's event publication channel for indexing.
 * Uses batch processing for improved throughput.
 */
public class EventSubscriber implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(EventSubscriber.class);

    // Event publication channel - cluster publishes events here
    public static final String EVENT_CHANNEL = "aeron:udp?endpoint=localhost:9020";
    public static final int EVENT_STREAM_ID = 1010;

    private final BatchEventProcessor batchProcessor;
    private final Aeron aeron;
    private final Subscription subscription;
    private final IdleStrategy idleStrategy = new SleepingMillisIdleStrategy(1);
    
    private final AtomicBoolean running = new AtomicBoolean(true);
    private Thread subscriberThread;
    private long eventCount = 0;

    public EventSubscriber(BatchEventProcessor batchProcessor, String aeronDir) {
        this.batchProcessor = batchProcessor;

        LOG.info("Starting event subscriber on {}...", EVENT_CHANNEL);
        LOG.info("Connecting to Aeron driver at: {}", aeronDir);

        this.aeron = Aeron.connect(
            new Aeron.Context()
                .aeronDirectoryName(aeronDir)
        );

        this.subscription = aeron.addSubscription(EVENT_CHANNEL, EVENT_STREAM_ID);
        
        LOG.info("Event subscriber connected (batch processing enabled)");
    }

    /**
     * Start subscribing to events.
     */
    public void start() {
        subscriberThread = new Thread(this::subscribeLoop, "event-subscriber");
        subscriberThread.setDaemon(true);
        subscriberThread.start();
        LOG.info("Event subscriber started, waiting for events on stream {}...", EVENT_STREAM_ID);
    }

    private void subscribeLoop() {
        final FragmentHandler fragmentHandler = (buffer, offset, length, header) -> {
            eventCount++;
            // Add to batch instead of processing immediately
            batchProcessor.addEvent(buffer, offset, length, 0, eventCount);
            
            if (eventCount % 1000 == 0) {
                LOG.info("Received {} events total", eventCount);
            }
        };

        while (running.get()) {
            try {
                // Poll more fragments per iteration for better throughput
                int fragments = subscription.poll(fragmentHandler, 100);
                
                if (fragments == 0) {
                    idleStrategy.idle();
                } else {
                    idleStrategy.reset();
                }
            } catch (Exception e) {
                LOG.warn("Error polling subscription: {}", e.getMessage());
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    @Override
    public void close() {
        running.set(false);
        if (subscriberThread != null) {
            try {
                subscriberThread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        subscription.close();
        aeron.close();
        LOG.info("Event subscriber closed. Total events received: {}", eventCount);
    }
}
