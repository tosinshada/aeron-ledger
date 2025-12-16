package com.ledger.indexer;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * Main entry point for the PostgreSQL Indexer service.
 * Subscribes to cluster events and projects them to PostgreSQL.
 */
public class IndexerMain {
    private static final Logger LOG = LoggerFactory.getLogger(IndexerMain.class);

    // Default Aeron directory (same as cluster)
    private static final String DEFAULT_AERON_DIR = "/tmp/aeron-ledger/aeron";

    public static void main(String[] args) {
        LOG.info("Starting Ledger Indexer Service...");

        // Database configuration from environment variables
        String jdbcUrl = System.getenv().getOrDefault("JDBC_URL", 
            "jdbc:postgresql://localhost:5432/aeron-ledger");
        String username = System.getenv().getOrDefault("DB_USERNAME", "postgres");
        String password = System.getenv().getOrDefault("DB_PASSWORD", "root");
        
        // Aeron directory - must match the cluster's aeron directory
        String aeronDir = System.getProperty("aeron.dir", DEFAULT_AERON_DIR);

        try {
            DataSource dataSource = createDataSource(jdbcUrl, username, password);
            initializeSchema(dataSource);
            
            AccountRepository accountRepository = new AccountRepository(dataSource);
            TransactionRepository transactionRepository = new TransactionRepository(dataSource);
            IndexerPositionRepository positionRepository = new IndexerPositionRepository(dataSource);
            
            EventProjector projector = new EventProjector(
                accountRepository, transactionRepository, positionRepository);
            
            // Start the event subscriber (connects to the cluster's Aeron driver)
            EventSubscriber eventSubscriber = new EventSubscriber(projector, aeronDir);
            
            // Add shutdown hook
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                LOG.info("Shutting down indexer...");
                eventSubscriber.close();
            }));
            
            // Start subscribing to events
            eventSubscriber.start();
            
            LOG.info("Indexer started. Listening for events on {}...", EventSubscriber.EVENT_CHANNEL);
            LOG.info("Make sure the cluster is running first!");
            
            // Keep the service running
            Thread.currentThread().join();
            
        } catch (Exception e) {
            LOG.error("Indexer failed to start", e);
            LOG.error("Make sure the cluster is running! The indexer connects to the cluster's Aeron driver.");
            System.exit(1);
        }
    }

    private static DataSource createDataSource(String jdbcUrl, String username, String password) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbcUrl);
        config.setUsername(username);
        config.setPassword(password);
        config.setMaximumPoolSize(10);
        config.setMinimumIdle(2);
        config.setConnectionTimeout(30000);
        config.setIdleTimeout(600000);
        config.setMaxLifetime(1800000);
        
        return new HikariDataSource(config);
    }

    private static void initializeSchema(DataSource dataSource) throws SQLException, IOException {
        LOG.info("Initializing database schema...");
        
        try (InputStream is = IndexerMain.class.getResourceAsStream("/db/schema.sql")) {
            if (is == null) {
                LOG.warn("Schema file not found, skipping initialization");
                return;
            }
            
            String schema = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            
            try (Connection conn = dataSource.getConnection();
                 Statement stmt = conn.createStatement()) {
                stmt.execute(schema);
            }
        }
        
        LOG.info("Schema initialized successfully");
    }
}
