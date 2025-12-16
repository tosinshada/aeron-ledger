package com.ledger.common.domain;

/**
 * Status of a transaction in the ledger.
 */
public enum TransactionStatus {
    /**
     * Transaction is awaiting processing.
     */
    PENDING,
    
    /**
     * Transaction has been successfully posted and balances updated.
     */
    POSTED,
    
    /**
     * Transaction was rejected due to validation failure.
     */
    REJECTED
}
