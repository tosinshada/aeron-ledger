package com.ledger.indexer;

import io.aeron.Aeron;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.client.RecordingDescriptorConsumer;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.SleepingMillisIdleStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Connects to Aeron Archive and replays cluster events for indexing.
 */
public class ArchiveReplayConsumer implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(ArchiveReplayConsumer.class);

    private static final String ARCHIVE_CONTROL_REQUEST = "aeron:udp?endpoint=localhost:8010";
    private static final String ARCHIVE_CONTROL_RESPONSE = "aeron:udp?endpoint=localhost:0";
    private static final String REPLAY_CHANNEL = "aeron:udp?endpoint=localhost:0";
    private static final int REPLAY_STREAM_ID = 1001;

    private final EventProjector eventProjector;
    private final IndexerPositionRepository positionRepository;
    private final MediaDriver mediaDriver;
    private final AeronArchive aeronArchive;
    private final IdleStrategy idleStrategy = new SleepingMillisIdleStrategy(10);
    
    private final AtomicBoolean running = new AtomicBoolean(true);
    private Thread replayThread;

    public ArchiveReplayConsumer(EventProjector eventProjector, 
                                  IndexerPositionRepository positionRepository) {
        this.eventProjector = eventProjector;
        this.positionRepository = positionRepository;

        LOG.info("Connecting to Aeron Archive...");

        this.mediaDriver = MediaDriver.launchEmbedded(
            new MediaDriver.Context()
                .threadingMode(ThreadingMode.SHARED)
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
        );

        this.aeronArchive = AeronArchive.connect(
            new AeronArchive.Context()
                .aeronDirectoryName(mediaDriver.aeronDirectoryName())
                .controlRequestChannel(ARCHIVE_CONTROL_REQUEST)
                .controlResponseChannel(ARCHIVE_CONTROL_RESPONSE)
        );

        LOG.info("Connected to Aeron Archive");
    }

    /**
     * Start replaying events from the archive.
     */
    public void start() {
        replayThread = new Thread(this::replayLoop, "archive-replay");
        replayThread.setDaemon(true);
        replayThread.start();
        LOG.info("Archive replay started");
    }

    private void replayLoop() {
        while (running.get()) {
            try {
                // Find the cluster log recording
                long recordingId = findLatestRecording();
                
                if (recordingId < 0) {
                    LOG.debug("No cluster recording found yet, waiting...");
                    Thread.sleep(5000);
                    continue;
                }

                // Get our last processed position
                IndexerPositionRepository.PositionRecord position = null;
                try {
                    position = positionRepository.getPosition();
                } catch (Exception e) {
                    LOG.debug("No saved position, starting from beginning");
                }

                long startPosition = (position != null && position.recordingId() == recordingId) 
                    ? position.position() 
                    : 0;

                LOG.info("Starting replay from recording {} at position {}", recordingId, startPosition);

                // Start replay
                replayFromPosition(recordingId, startPosition);

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                LOG.error("Error in replay loop", e);
                try {
                    Thread.sleep(5000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    private long findLatestRecording() {
        AtomicLong latestRecordingId = new AtomicLong(-1);
        AtomicLong latestStartTimestamp = new AtomicLong(-1);

        RecordingDescriptorConsumer consumer = (controlSessionId, correlationId, recordingId,
                startTimestamp, stopTimestamp, startPosition, stopPosition,
                initialTermId, segmentFileLength, termBufferLength, mtuLength,
                sessionId, streamId, strippedChannel, originalChannel, sourceIdentity) -> {
            
            // Look for cluster log recordings (typically stream ID 103 for consensus log)
            if (startTimestamp > latestStartTimestamp.get()) {
                latestStartTimestamp.set(startTimestamp);
                latestRecordingId.set(recordingId);
                LOG.debug("Found recording: id={}, stream={}, channel={}", 
                    recordingId, streamId, strippedChannel);
            }
        };

        // List all recordings
        int count = aeronArchive.listRecordings(0, Integer.MAX_VALUE, consumer);
        LOG.debug("Found {} recordings in archive", count);

        return latestRecordingId.get();
    }

    private void replayFromPosition(long recordingId, long startPosition) {
        try (Aeron aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(mediaDriver.aeronDirectoryName()))) {
            
            long length = Long.MAX_VALUE; // Replay until end
            
            long replaySessionId = aeronArchive.startReplay(
                recordingId, startPosition, length, REPLAY_CHANNEL, REPLAY_STREAM_ID);

            String replayChannelUri = REPLAY_CHANNEL + "|session-id=" + replaySessionId;
            
            try (Subscription subscription = aeron.addSubscription(replayChannelUri, REPLAY_STREAM_ID)) {
                
                while (running.get() && !subscription.isClosed()) {
                    int fragments = subscription.poll((buffer, offset, len, header) -> {
                        long position = header.position();
                        eventProjector.processEvent(buffer, offset, len, recordingId, position);
                    }, 10);

                    if (fragments == 0) {
                        idleStrategy.idle();
                    } else {
                        idleStrategy.reset();
                    }
                }
            }
        } catch (Exception e) {
            LOG.warn("Replay ended: {}", e.getMessage());
        }
    }

    @Override
    public void close() {
        running.set(false);
        if (replayThread != null) {
            try {
                replayThread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        aeronArchive.close();
        mediaDriver.close();
    }
}
