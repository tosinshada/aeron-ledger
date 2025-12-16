package com.ledger.common.domain;

import java.util.Objects;

/**
 * Represents a single entry (line item) in a transaction.
 * Each entry debits or credits a specific account.
 * In double-entry bookkeeping, the sum of debits must equal the sum of credits.
 */
public final class Entry {
    private final String accountId;
    private final long debitAmount;  // In minor units (cents), 0 if credit entry
    private final long creditAmount; // In minor units (cents), 0 if debit entry
    private final long newBalance;   // Account balance after this entry was applied

    public Entry(String accountId, long debitAmount, long creditAmount) {
        this(accountId, debitAmount, creditAmount, 0L);
    }

    public Entry(String accountId, long debitAmount, long creditAmount, long newBalance) {
        this.accountId = Objects.requireNonNull(accountId, "accountId");
        if (debitAmount < 0 || creditAmount < 0) {
            throw new IllegalArgumentException("Amounts cannot be negative");
        }
        if (debitAmount > 0 && creditAmount > 0) {
            throw new IllegalArgumentException("Entry cannot have both debit and credit amounts");
        }
        if (debitAmount == 0 && creditAmount == 0) {
            throw new IllegalArgumentException("Entry must have either a debit or credit amount");
        }
        this.debitAmount = debitAmount;
        this.creditAmount = creditAmount;
        this.newBalance = newBalance;
    }

    public String getAccountId() {
        return accountId;
    }

    public long getDebitAmount() {
        return debitAmount;
    }

    public long getCreditAmount() {
        return creditAmount;
    }

    public long getNewBalance() {
        return newBalance;
    }

    public boolean isDebit() {
        return debitAmount > 0;
    }

    public boolean isCredit() {
        return creditAmount > 0;
    }

    /**
     * Creates a new entry with the updated balance after application.
     */
    public Entry withNewBalance(long newBalance) {
        return new Entry(accountId, debitAmount, creditAmount, newBalance);
    }

    /**
     * Creates a debit entry for the given account and amount.
     */
    public static Entry debit(String accountId, long amount) {
        return new Entry(accountId, amount, 0L);
    }

    /**
     * Creates a credit entry for the given account and amount.
     */
    public static Entry credit(String accountId, long amount) {
        return new Entry(accountId, 0L, amount);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof Entry entry)) return false;
        return debitAmount == entry.debitAmount &&
                creditAmount == entry.creditAmount &&
                accountId.equals(entry.accountId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(accountId, debitAmount, creditAmount);
    }

    @Override
    public String toString() {
        return "Entry{" +
                "accountId='" + accountId + '\'' +
                ", debit=" + debitAmount +
                ", credit=" + creditAmount +
                ", newBalance=" + newBalance +
                '}';
    }
}
