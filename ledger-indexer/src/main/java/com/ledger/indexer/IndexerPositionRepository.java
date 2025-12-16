package com.ledger.indexer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.*;

/**
 * Repository for tracking indexer position in the event stream.
 */
public class IndexerPositionRepository {
    private static final Logger LOG = LoggerFactory.getLogger(IndexerPositionRepository.class);
    
    private final DataSource dataSource;

    public IndexerPositionRepository(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    /**
     * Gets the current position.
     */
    public PositionRecord getPosition() throws SQLException {
        String sql = "SELECT recording_id, position FROM indexer_position WHERE id = 1";
        
        try (Connection conn = dataSource.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql);
             ResultSet rs = stmt.executeQuery()) {
            if (rs.next()) {
                return new PositionRecord(rs.getLong("recording_id"), rs.getLong("position"));
            }
        }
        
        return null;
    }

    /**
     * Updates the current position.
     */
    public void updatePosition(long recordingId, long position) throws SQLException {
        String sql = """
            INSERT INTO indexer_position (id, recording_id, position)
            VALUES (1, ?, ?)
            ON CONFLICT (id) DO UPDATE SET recording_id = ?, position = ?
            """;
        
        try (Connection conn = dataSource.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setLong(1, recordingId);
            stmt.setLong(2, position);
            stmt.setLong(3, recordingId);
            stmt.setLong(4, position);
            stmt.executeUpdate();
        }
        
        LOG.debug("Updated position: recording={}, pos={}", recordingId, position);
    }

    public record PositionRecord(long recordingId, long position) {}
}
