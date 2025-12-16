package com.ledger.common.domain;

/**
 * Type of account in the ledger following standard accounting categories.
 */
public enum AccountType {
    /**
     * Assets - resources owned (e.g., Cash, Accounts Receivable).
     * Normal balance: Debit increases, Credit decreases.
     */
    ASSET,
    
    /**
     * Liabilities - obligations owed (e.g., Accounts Payable, Loans).
     * Normal balance: Credit increases, Debit decreases.
     */
    LIABILITY,
    
    /**
     * Equity - owner's stake (e.g., Capital, Retained Earnings).
     * Normal balance: Credit increases, Debit decreases.
     */
    EQUITY,
    
    /**
     * Revenue - income earned (e.g., Sales, Service Revenue).
     * Normal balance: Credit increases, Debit decreases.
     */
    REVENUE,
    
    /**
     * Expenses - costs incurred (e.g., Rent, Salaries).
     * Normal balance: Debit increases, Credit decreases.
     */
    EXPENSE;

    /**
     * Returns true if debits increase this account type's balance.
     */
    public boolean isDebitNormal() {
        return this == ASSET || this == EXPENSE;
    }

    /**
     * Returns true if credits increase this account type's balance.
     */
    public boolean isCreditNormal() {
        return this == LIABILITY || this == EQUITY || this == REVENUE;
    }
}
