package com.ledger.indexer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Holds a batch of decoded events ready for bulk database operations.
 */
public class EventBatch {
    
    // Decoded account creation events
    private final List<AccountCreatedData> accountsCreated = new ArrayList<>();
    
    // Decoded transaction events
    private final List<TransactionPostedData> transactionsPosted = new ArrayList<>();
    
    // Final account balances (account ID -> latest balance)
    private final Map<String, Long> accountBalanceUpdates = new HashMap<>();
    
    // Position tracking
    private long recordingId;
    private long lastPosition;
    private int eventCount = 0;

    public void addAccountCreated(AccountCreatedData data) {
        accountsCreated.add(data);
        eventCount++;
    }

    public void addTransactionPosted(TransactionPostedData data) {
        transactionsPosted.add(data);
        // Track final balances for each account
        for (var entry : data.entries()) {
            accountBalanceUpdates.put(entry.accountId(), entry.newBalance());
        }
        eventCount++;
    }

    public void updatePosition(long recordingId, long position) {
        this.recordingId = recordingId;
        this.lastPosition = position;
    }

    public List<AccountCreatedData> getAccountsCreated() {
        return accountsCreated;
    }

    public List<TransactionPostedData> getTransactionsPosted() {
        return transactionsPosted;
    }

    public Map<String, Long> getAccountBalanceUpdates() {
        return accountBalanceUpdates;
    }

    public long getRecordingId() {
        return recordingId;
    }

    public long getLastPosition() {
        return lastPosition;
    }

    public int getEventCount() {
        return eventCount;
    }

    public boolean isEmpty() {
        return eventCount == 0;
    }

    public void clear() {
        accountsCreated.clear();
        transactionsPosted.clear();
        accountBalanceUpdates.clear();
        eventCount = 0;
    }

    // ==================== Data Records ====================

    /**
     * Decoded account creation event data.
     */
    public record AccountCreatedData(
        long correlationId,
        String accountId,
        String accountName,
        String accountType,
        long timestamp
    ) {}

    /**
     * Decoded transaction posted event data.
     */
    public record TransactionPostedData(
        long correlationId,
        String transactionId,
        String description,
        String status,
        long timestamp,
        List<EntryData> entries
    ) {}

    /**
     * Decoded entry data within a transaction.
     */
    public record EntryData(
        String accountId,
        long debitAmount,
        long creditAmount,
        long newBalance
    ) {}
}
