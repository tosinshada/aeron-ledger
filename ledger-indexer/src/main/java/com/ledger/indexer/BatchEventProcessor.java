package com.ledger.indexer;

import com.ledger.common.codec.*;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Accumulates events and processes them in batches for improved throughput.
 * 
 * Batches are flushed when:
 * 1. Batch size reaches the configured maximum
 * 2. Time since last flush exceeds the flush interval
 */
public class BatchEventProcessor implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(BatchEventProcessor.class);

    private static final int DEFAULT_BATCH_SIZE = 100;
    private static final long DEFAULT_FLUSH_INTERVAL_MS = 100;

    private final int batchSize;
    private final long flushIntervalMs;
    
    private final AccountRepository accountRepository;
    private final TransactionRepository transactionRepository;
    private final IndexerPositionRepository positionRepository;
    
    // SBE Decoders (not thread-safe, accessed under lock)
    private final MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();
    private final AccountCreatedEventDecoder accountCreatedDecoder = new AccountCreatedEventDecoder();
    private final TransactionPostedEventDecoder transactionPostedDecoder = new TransactionPostedEventDecoder();
    
    // Batch accumulation
    private EventBatch currentBatch = new EventBatch();
    private final ReentrantLock batchLock = new ReentrantLock();
    
    // Scheduled flush
    private final ScheduledExecutorService scheduler;
    private volatile boolean closed = false;

    public BatchEventProcessor(AccountRepository accountRepository,
                               TransactionRepository transactionRepository,
                               IndexerPositionRepository positionRepository) {
        this(accountRepository, transactionRepository, positionRepository, 
             DEFAULT_BATCH_SIZE, DEFAULT_FLUSH_INTERVAL_MS);
    }

    public BatchEventProcessor(AccountRepository accountRepository,
                               TransactionRepository transactionRepository,
                               IndexerPositionRepository positionRepository,
                               int batchSize,
                               long flushIntervalMs) {
        this.accountRepository = accountRepository;
        this.transactionRepository = transactionRepository;
        this.positionRepository = positionRepository;
        this.batchSize = batchSize;
        this.flushIntervalMs = flushIntervalMs;
        
        // Start scheduled flush thread
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "batch-flush-scheduler");
            t.setDaemon(true);
            return t;
        });
        
        scheduler.scheduleAtFixedRate(this::scheduledFlush, 
            flushIntervalMs, flushIntervalMs, TimeUnit.MILLISECONDS);
        
        LOG.info("BatchEventProcessor started: batchSize={}, flushIntervalMs={}", 
            batchSize, flushIntervalMs);
    }

    /**
     * Add an event to the current batch. Triggers flush if batch is full.
     */
    public void addEvent(DirectBuffer buffer, int offset, int length, 
                         long recordingId, long position) {
        batchLock.lock();
        try {
            decodeAndAddEvent(buffer, offset, length, recordingId, position);
            
            if (currentBatch.getEventCount() >= batchSize) {
                flushBatchInternal();
            }
        } finally {
            batchLock.unlock();
        }
    }

    /**
     * Force flush of current batch.
     */
    public void flush() {
        batchLock.lock();
        try {
            flushBatchInternal();
        } finally {
            batchLock.unlock();
        }
    }

    private void scheduledFlush() {
        if (closed) return;
        
        batchLock.lock();
        try {
            if (!currentBatch.isEmpty()) {
                LOG.debug("Scheduled flush triggered with {} events", currentBatch.getEventCount());
                flushBatchInternal();
            }
        } finally {
            batchLock.unlock();
        }
    }

    private void decodeAndAddEvent(DirectBuffer buffer, int offset, int length,
                                   long recordingId, long position) {
        headerDecoder.wrap(buffer, offset);
        final int templateId = headerDecoder.templateId();

        switch (templateId) {
            case AccountCreatedEventDecoder.TEMPLATE_ID -> 
                decodeAccountCreated(buffer, offset);
            case TransactionPostedEventDecoder.TEMPLATE_ID -> 
                decodeTransactionPosted(buffer, offset);
            default -> 
                LOG.trace("Ignoring message template: {}", templateId);
        }
        
        currentBatch.updatePosition(recordingId, position);
    }

    private void decodeAccountCreated(DirectBuffer buffer, int offset) {
        accountCreatedDecoder.wrap(buffer, offset + MessageHeaderDecoder.ENCODED_LENGTH,
            headerDecoder.blockLength(), headerDecoder.version());

        long correlationId = accountCreatedDecoder.correlationId();
        String accountId = accountCreatedDecoder.accountId();
        String accountType = accountCreatedDecoder.accountType().name();
        long timestamp = accountCreatedDecoder.timestamp();
        String accountName = cleanString(accountCreatedDecoder.accountName());

        currentBatch.addAccountCreated(new EventBatch.AccountCreatedData(
            correlationId, accountId, accountName, accountType, timestamp));
    }

    private void decodeTransactionPosted(DirectBuffer buffer, int offset) {
        transactionPostedDecoder.wrap(buffer, offset + MessageHeaderDecoder.ENCODED_LENGTH,
            headerDecoder.blockLength(), headerDecoder.version());

        long correlationId = transactionPostedDecoder.correlationId();
        String transactionId = transactionPostedDecoder.transactionId();
        long timestamp = transactionPostedDecoder.timestamp();
        String status = transactionPostedDecoder.status().name();

        List<EventBatch.EntryData> entries = new ArrayList<>();
        for (var entryDecoder : transactionPostedDecoder.entries()) {
            entries.add(new EventBatch.EntryData(
                entryDecoder.accountId(),
                entryDecoder.debitAmount(),
                entryDecoder.creditAmount(),
                entryDecoder.newBalance()
            ));
        }

        String description = cleanString(transactionPostedDecoder.description());

        currentBatch.addTransactionPosted(new EventBatch.TransactionPostedData(
            correlationId, transactionId, description, status, timestamp, entries));
    }

    private void flushBatchInternal() {
        if (currentBatch.isEmpty()) {
            return;
        }

        int eventCount = currentBatch.getEventCount();
        long startTime = System.nanoTime();

        try {
            // Batch insert accounts
            if (!currentBatch.getAccountsCreated().isEmpty()) {
                accountRepository.insertBatch(currentBatch.getAccountsCreated());
            }

            // Batch insert transactions
            if (!currentBatch.getTransactionsPosted().isEmpty()) {
                transactionRepository.insertTransactionsBatch(currentBatch.getTransactionsPosted());
            }

            // Batch update account balances (final state only)
            if (!currentBatch.getAccountBalanceUpdates().isEmpty()) {
                accountRepository.updateBalancesBatch(currentBatch.getAccountBalanceUpdates());
            }

            // Update position once per batch
            positionRepository.updatePosition(
                currentBatch.getRecordingId(), 
                currentBatch.getLastPosition());

            long elapsedMs = (System.nanoTime() - startTime) / 1_000_000;
            LOG.info("Flushed batch: {} events in {}ms", eventCount, elapsedMs);

        } catch (SQLException e) {
            LOG.error("Failed to flush batch of {} events", eventCount, e);
            // In production: implement retry or dead-letter queue
        }

        currentBatch.clear();
    }

    private String cleanString(String input) {
        if (input == null) {
            return "";
        }
        int nullIndex = input.indexOf('\0');
        if (nullIndex >= 0) {
            return input.substring(0, nullIndex);
        }
        return input;
    }

    @Override
    public void close() {
        closed = true;
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        
        // Final flush
        flush();
        LOG.info("BatchEventProcessor closed");
    }
}
