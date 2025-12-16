package com.ledger.indexer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.*;
import java.time.Instant;
import java.util.List;

/**
 * Repository for transaction and entry data in PostgreSQL.
 */
public class TransactionRepository {
    private static final Logger LOG = LoggerFactory.getLogger(TransactionRepository.class);
    
    private final DataSource dataSource;

    public TransactionRepository(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    /**
     * Inserts a transaction with its entries.
     */
    public void insertTransaction(String id, String description, String status, 
                                   long timestamp, List<EntryRecord> entries) throws SQLException {
        String txSql = """
            INSERT INTO transactions (id, description, status, timestamp)
            VALUES (?, ?, ?, ?)
            ON CONFLICT (id) DO NOTHING
            """;
        
        String entrySql = """
            INSERT INTO entries (transaction_id, account_id, debit_amount, credit_amount, new_balance)
            VALUES (?, ?, ?, ?, ?)
            """;
        
        Timestamp ts = Timestamp.from(Instant.ofEpochMilli(timestamp));
        
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            
            try {
                // Insert transaction
                try (PreparedStatement stmt = conn.prepareStatement(txSql)) {
                    stmt.setString(1, id);
                    stmt.setString(2, description);
                    stmt.setString(3, status);
                    stmt.setTimestamp(4, ts);
                    stmt.executeUpdate();
                }
                
                // Insert entries
                try (PreparedStatement stmt = conn.prepareStatement(entrySql)) {
                    for (EntryRecord entry : entries) {
                        stmt.setString(1, id);
                        stmt.setString(2, entry.accountId());
                        stmt.setLong(3, entry.debitAmount());
                        stmt.setLong(4, entry.creditAmount());
                        stmt.setLong(5, entry.newBalance());
                        stmt.addBatch();
                    }
                    stmt.executeBatch();
                }
                
                conn.commit();
                LOG.debug("Inserted transaction {} with {} entries", id, entries.size());
                
            } catch (SQLException e) {
                conn.rollback();
                throw e;
            }
        }
    }

    /**
     * Batch inserts multiple transactions with their entries in a single database transaction.
     */
    public void insertTransactionsBatch(java.util.List<EventBatch.TransactionPostedData> transactions) 
            throws SQLException {
        if (transactions.isEmpty()) {
            return;
        }

        String txSql = """
            INSERT INTO transactions (id, description, status, timestamp)
            VALUES (?, ?, ?, ?)
            ON CONFLICT (id) DO NOTHING
            """;
        
        String entrySql = """
            INSERT INTO entries (transaction_id, account_id, debit_amount, credit_amount, new_balance)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT DO NOTHING
            """;
        
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            
            try {
                // Batch insert all transactions
                try (PreparedStatement stmt = conn.prepareStatement(txSql)) {
                    for (var tx : transactions) {
                        Timestamp ts = Timestamp.from(Instant.ofEpochMilli(tx.timestamp()));
                        stmt.setString(1, tx.transactionId());
                        stmt.setString(2, tx.description());
                        stmt.setString(3, tx.status());
                        stmt.setTimestamp(4, ts);
                        stmt.addBatch();
                    }
                    stmt.executeBatch();
                }
                
                // Batch insert all entries
                try (PreparedStatement stmt = conn.prepareStatement(entrySql)) {
                    for (var tx : transactions) {
                        for (var entry : tx.entries()) {
                            stmt.setString(1, tx.transactionId());
                            stmt.setString(2, entry.accountId());
                            stmt.setLong(3, entry.debitAmount());
                            stmt.setLong(4, entry.creditAmount());
                            stmt.setLong(5, entry.newBalance());
                            stmt.addBatch();
                        }
                    }
                    stmt.executeBatch();
                }
                
                conn.commit();
                LOG.debug("Batch inserted {} transactions", transactions.size());
                
            } catch (SQLException e) {
                conn.rollback();
                throw e;
            }
        }
    }

    /**
     * Gets a transaction by ID.
     */
    public TransactionRecord findById(String id) throws SQLException {
        String sql = "SELECT id, description, status, timestamp FROM transactions WHERE id = ?";
        
        try (Connection conn = dataSource.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, id);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return new TransactionRecord(
                        rs.getString("id"),
                        rs.getString("description"),
                        rs.getString("status"),
                        rs.getTimestamp("timestamp").getTime()
                    );
                }
            }
        }
        
        return null;
    }

    public record EntryRecord(String accountId, long debitAmount, long creditAmount, long newBalance) {}
    public record TransactionRecord(String id, String description, String status, long timestamp) {}
}
