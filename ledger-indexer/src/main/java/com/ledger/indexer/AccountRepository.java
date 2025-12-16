package com.ledger.indexer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.*;
import java.time.Instant;

/**
 * Repository for account data in PostgreSQL.
 */
public class AccountRepository {
    private static final Logger LOG = LoggerFactory.getLogger(AccountRepository.class);
    
    private final DataSource dataSource;

    public AccountRepository(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    /**
     * Inserts a new account.
     */
    public void insert(String id, String name, String type, long createdAt) throws SQLException {
        String sql = """
            INSERT INTO accounts (id, name, type, balance, created_at, updated_at)
            VALUES (?, ?, ?, 0, ?, ?)
            ON CONFLICT (id) DO NOTHING
            """;
        
        Timestamp timestamp = Timestamp.from(Instant.ofEpochMilli(createdAt));
        
        try (Connection conn = dataSource.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, id);
            stmt.setString(2, name);
            stmt.setString(3, type);
            stmt.setTimestamp(4, timestamp);
            stmt.setTimestamp(5, timestamp);
            stmt.executeUpdate();
        }
        
        LOG.debug("Inserted account: {}", id);
    }

    /**
     * Updates account balance.
     */
    public void updateBalance(String id, long newBalance) throws SQLException {
        String sql = "UPDATE accounts SET balance = ? WHERE id = ?";
        
        try (Connection conn = dataSource.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setLong(1, newBalance);
            stmt.setString(2, id);
            stmt.executeUpdate();
        }
        
        LOG.debug("Updated account {} balance to {}", id, newBalance);
    }

    /**
     * Batch insert accounts.
     */
    public void insertBatch(java.util.List<EventBatch.AccountCreatedData> accounts) throws SQLException {
        if (accounts.isEmpty()) {
            return;
        }

        String sql = """
            INSERT INTO accounts (id, name, type, balance, created_at, updated_at)
            VALUES (?, ?, ?, 0, ?, ?)
            ON CONFLICT (id) DO NOTHING
            """;
        
        try (Connection conn = dataSource.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            for (var account : accounts) {
                Timestamp timestamp = Timestamp.from(Instant.ofEpochMilli(account.timestamp()));
                stmt.setString(1, account.accountId());
                stmt.setString(2, account.accountName());
                stmt.setString(3, account.accountType());
                stmt.setTimestamp(4, timestamp);
                stmt.setTimestamp(5, timestamp);
                stmt.addBatch();
            }
            
            stmt.executeBatch();
            LOG.debug("Batch inserted {} accounts", accounts.size());
        }
    }

    /**
     * Batch update account balances.
     */
    public void updateBalancesBatch(java.util.Map<String, Long> balances) throws SQLException {
        if (balances.isEmpty()) {
            return;
        }

        String sql = "UPDATE accounts SET balance = ?, updated_at = ? WHERE id = ?";
        Timestamp now = Timestamp.from(Instant.now());
        
        try (Connection conn = dataSource.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            for (var entry : balances.entrySet()) {
                stmt.setLong(1, entry.getValue());
                stmt.setTimestamp(2, now);
                stmt.setString(3, entry.getKey());
                stmt.addBatch();
            }
            
            stmt.executeBatch();
            LOG.debug("Batch updated {} account balances", balances.size());
        }
    }

    /**
     * Gets account by ID.
     */
    public AccountRecord findById(String id) throws SQLException {
        String sql = "SELECT id, name, type, balance, created_at FROM accounts WHERE id = ?";
        
        try (Connection conn = dataSource.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, id);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return new AccountRecord(
                        rs.getString("id"),
                        rs.getString("name"),
                        rs.getString("type"),
                        rs.getLong("balance"),
                        rs.getTimestamp("created_at").getTime()
                    );
                }
            }
        }
        
        return null;
    }

    public record AccountRecord(String id, String name, String type, long balance, long createdAt) {}
}
