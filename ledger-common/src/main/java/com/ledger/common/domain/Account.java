package com.ledger.common.domain;

import java.util.Objects;

/**
 * Represents an account in the ledger.
 * Accounts hold a balance and are categorized by type for proper debit/credit handling.
 */
public final class Account {
    private final String id;
    private final String name;
    private final AccountType type;
    private final long createdAt;
    private long balance; // In minor units (cents)

    public Account(String id, String name, AccountType type, long createdAt) {
        this(id, name, type, createdAt, 0L);
    }

    public Account(String id, String name, AccountType type, long createdAt, long balance) {
        this.id = Objects.requireNonNull(id, "id");
        this.name = Objects.requireNonNull(name, "name");
        this.type = Objects.requireNonNull(type, "type");
        this.createdAt = createdAt;
        this.balance = balance;
    }

    public String getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public AccountType getType() {
        return type;
    }

    public long getCreatedAt() {
        return createdAt;
    }

    public long getBalance() {
        return balance;
    }

    /**
     * Applies a debit to this account.
     * For asset/expense accounts: increases balance.
     * For liability/equity/revenue accounts: decreases balance.
     */
    public void applyDebit(long amount) {
        if (type.isDebitNormal()) {
            balance += amount;
        } else {
            balance -= amount;
        }
    }

    /**
     * Applies a credit to this account.
     * For liability/equity/revenue accounts: increases balance.
     * For asset/expense accounts: decreases balance.
     */
    public void applyCredit(long amount) {
        if (type.isCreditNormal()) {
            balance += amount;
        } else {
            balance -= amount;
        }
    }

    /**
     * Creates a copy of this account for snapshot purposes.
     */
    public Account copy() {
        return new Account(id, name, type, createdAt, balance);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof Account account)) return false;
        return id.equals(account.id);
    }

    @Override
    public int hashCode() {
        return id.hashCode();
    }

    @Override
    public String toString() {
        return "Account{" +
                "id='" + id + '\'' +
                ", name='" + name + '\'' +
                ", type=" + type +
                ", balance=" + balance +
                '}';
    }
}
