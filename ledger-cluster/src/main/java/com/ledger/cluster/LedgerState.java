package com.ledger.cluster;

import com.ledger.common.domain.Account;
import com.ledger.common.domain.AccountType;
import com.ledger.common.domain.Entry;
import com.ledger.common.domain.Transaction;
import com.ledger.common.domain.TransactionStatus;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory state for the ledger.
 * This class is NOT thread-safe - it's designed to be used within Aeron's single-threaded model.
 */
public class LedgerState {
    private final Map<String, Account> accounts = new HashMap<>();
    private final Map<String, Transaction> transactions = new HashMap<>();

    public LedgerState() {
    }

    // ==================== Account Operations ====================

    /**
     * Creates a new account in the ledger.
     * @return the created account, or null if account already exists
     */
    public Account createAccount(String id, String name, AccountType type, long timestamp) {
        if (accounts.containsKey(id)) {
            return null;
        }
        Account account = new Account(id, name, type, timestamp);
        accounts.put(id, account);
        return account;
    }

    /**
     * Gets an account by ID.
     */
    public Account getAccount(String id) {
        return accounts.get(id);
    }

    /**
     * Checks if an account exists.
     */
    public boolean hasAccount(String id) {
        return accounts.containsKey(id);
    }

    /**
     * Gets all accounts (for snapshotting).
     */
    public Collection<Account> getAllAccounts() {
        return Collections.unmodifiableCollection(accounts.values());
    }

    /**
     * Gets account count.
     */
    public int getAccountCount() {
        return accounts.size();
    }

    // ==================== Transaction Operations ====================

    /**
     * Posts a transaction with the given entries.
     * Validates that:
     * 1. All accounts exist
     * 2. Debits equal credits (balanced)
     * 
     * @return Result containing the posted transaction or rejection reason
     */
    public PostTransactionResult postTransaction(String transactionId, long timestamp, 
                                                  String description, List<Entry> entries) {
        // Validate transaction doesn't already exist
        if (transactions.containsKey(transactionId)) {
            return PostTransactionResult.rejected("Transaction already exists: " + transactionId);
        }

        // Validate all accounts exist
        for (Entry entry : entries) {
            if (!hasAccount(entry.getAccountId())) {
                return PostTransactionResult.rejected("Account not found: " + entry.getAccountId());
            }
        }

        // Create transaction to validate balance
        Transaction transaction = new Transaction(
            transactionId, timestamp, description, entries, TransactionStatus.PENDING
        );

        if (!transaction.isBalanced()) {
            return PostTransactionResult.rejected(
                String.format("Transaction not balanced: debits=%d, credits=%d",
                    transaction.getTotalDebits(), transaction.getTotalCredits())
            );
        }

        // Apply entries to accounts and collect updated entries with new balances
        List<Entry> appliedEntries = new ArrayList<>();
        for (Entry entry : entries) {
            Account account = accounts.get(entry.getAccountId());
            
            if (entry.isDebit()) {
                account.applyDebit(entry.getDebitAmount());
            } else {
                account.applyCredit(entry.getCreditAmount());
            }
            
            appliedEntries.add(entry.withNewBalance(account.getBalance()));
        }

        // Store posted transaction
        Transaction postedTransaction = transaction
            .withEntries(appliedEntries)
            .withStatus(TransactionStatus.POSTED);
        transactions.put(transactionId, postedTransaction);

        return PostTransactionResult.success(postedTransaction);
    }

    /**
     * Gets a transaction by ID.
     */
    public Transaction getTransaction(String id) {
        return transactions.get(id);
    }

    // ==================== Snapshot Operations ====================

    /**
     * Clears all state (used before loading snapshot).
     */
    public void clear() {
        accounts.clear();
        transactions.clear();
    }

    /**
     * Restores an account from snapshot.
     */
    public void restoreAccount(Account account) {
        accounts.put(account.getId(), account);
    }

    // ==================== Result Types ====================

    public static class PostTransactionResult {
        private final boolean success;
        private final Transaction transaction;
        private final String rejectionReason;

        private PostTransactionResult(boolean success, Transaction transaction, String rejectionReason) {
            this.success = success;
            this.transaction = transaction;
            this.rejectionReason = rejectionReason;
        }

        public static PostTransactionResult success(Transaction transaction) {
            return new PostTransactionResult(true, transaction, null);
        }

        public static PostTransactionResult rejected(String reason) {
            return new PostTransactionResult(false, null, reason);
        }

        public boolean isSuccess() {
            return success;
        }

        public Transaction getTransaction() {
            return transaction;
        }

        public String getRejectionReason() {
            return rejectionReason;
        }
    }
}
