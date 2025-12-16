package com.ledger.common.domain;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Represents a transaction in the ledger.
 * A transaction contains multiple entries that must balance (total debits = total credits).
 */
public final class Transaction {
    private final String id;
    private final long timestamp;
    private final String description;
    private final List<Entry> entries;
    private final TransactionStatus status;

    public Transaction(String id, long timestamp, String description, 
                       List<Entry> entries, TransactionStatus status) {
        this.id = Objects.requireNonNull(id, "id");
        this.timestamp = timestamp;
        this.description = Objects.requireNonNull(description, "description");
        this.entries = Collections.unmodifiableList(new ArrayList<>(entries));
        this.status = Objects.requireNonNull(status, "status");
    }

    public String getId() {
        return id;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public String getDescription() {
        return description;
    }

    public List<Entry> getEntries() {
        return entries;
    }

    public TransactionStatus getStatus() {
        return status;
    }

    /**
     * Returns the total debit amount across all entries.
     */
    public long getTotalDebits() {
        return entries.stream()
                .mapToLong(Entry::getDebitAmount)
                .sum();
    }

    /**
     * Returns the total credit amount across all entries.
     */
    public long getTotalCredits() {
        return entries.stream()
                .mapToLong(Entry::getCreditAmount)
                .sum();
    }

    /**
     * Returns true if the transaction is balanced (debits equal credits).
     */
    public boolean isBalanced() {
        return getTotalDebits() == getTotalCredits();
    }

    /**
     * Creates a new transaction with updated entries (containing new balances).
     */
    public Transaction withEntries(List<Entry> newEntries) {
        return new Transaction(id, timestamp, description, newEntries, status);
    }

    /**
     * Creates a new transaction with the given status.
     */
    public Transaction withStatus(TransactionStatus newStatus) {
        return new Transaction(id, timestamp, description, entries, newStatus);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof Transaction that)) return false;
        return id.equals(that.id);
    }

    @Override
    public int hashCode() {
        return id.hashCode();
    }

    @Override
    public String toString() {
        return "Transaction{" +
                "id='" + id + '\'' +
                ", timestamp=" + timestamp +
                ", description='" + description + '\'' +
                ", status=" + status +
                ", entries=" + entries.size() +
                ", balanced=" + isBalanced() +
                '}';
    }
}
