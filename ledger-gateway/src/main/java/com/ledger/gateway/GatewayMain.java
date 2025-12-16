package com.ledger.gateway;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.ledger.client.LedgerClient;
import com.ledger.client.LedgerClient.TransactionEntry;
import io.javalin.Javalin;
import io.javalin.http.Context;
import io.javalin.json.JavalinJackson;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * REST API Gateway for the Ledger service.
 * Provides HTTP endpoints for account and transaction management.
 */
public class GatewayMain {
    private static final Logger LOG = LoggerFactory.getLogger(GatewayMain.class);
    private static final int PORT = 8080;
    private static final long TIMEOUT_SECONDS = 10;

    private static LedgerClient ledgerClient;

    public static void main(String[] args) {
        LOG.info("Starting Ledger Gateway...");

        // Connect to cluster
        ledgerClient = new LedgerClient("0=localhost:9010");

        ObjectMapper objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());

        Javalin app = Javalin.create(config -> {
            config.jsonMapper(new JavalinJackson(objectMapper, true));
            config.http.defaultContentType = "application/json";
        });

        // Health check
        app.get("/health", ctx -> ctx.json(Map.of("status", "healthy")));

        // Account endpoints
        app.post("/api/accounts", GatewayMain::createAccount);
        app.get("/api/accounts/{id}", GatewayMain::getAccount);

        // Transaction endpoints
        app.post("/api/transactions", GatewayMain::postTransaction);

        // Shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("Shutting down gateway...");
            ledgerClient.close();
        }));

        app.start(PORT);
        LOG.info("Gateway started on http://localhost:{}", PORT);
        LOG.info("Endpoints:");
        LOG.info("  POST /api/accounts       - Create account");
        LOG.info("  GET  /api/accounts/{id}  - Get account");
        LOG.info("  POST /api/transactions   - Post transaction");
    }

    private static void createAccount(Context ctx) {
        try {
            CreateAccountRequest request = ctx.bodyAsClass(CreateAccountRequest.class);
            
            String accountId = request.id != null ? request.id : UUID.randomUUID().toString();
            
            var response = ledgerClient.createAccount(
                accountId, 
                request.name, 
                request.type
            ).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            if (response.isSuccess()) {
                ctx.status(201).json(Map.of(
                    "success", true,
                    "accountId", accountId,
                    "message", response.getMessage() != null ? response.getMessage() : "Account created"
                ));
            } else {
                ctx.status(400).json(Map.of(
                    "success", false,
                    "error", response.getError() != null ? response.getError() : "Unknown error"
                ));
            }
        } catch (Exception e) {
            LOG.error("Error creating account", e);
            ctx.status(500).json(Map.of("error", e.getMessage() != null ? e.getMessage() : "Internal server error"));
        }
    }

    private static void getAccount(Context ctx) {
        try {
            String accountId = ctx.pathParam("id");
            
            var response = ledgerClient.getAccount(accountId)
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            if (response.isSuccess()) {
                ctx.json(Map.of(
                    "success", true,
                    "account", Map.of(
                        "id", response.getAccountId() != null ? response.getAccountId() : "",
                        "name", response.getAccountName() != null ? response.getAccountName() : "",
                        "type", response.getAccountType() != null ? response.getAccountType() : "",
                        "balance", response.getBalance()
                    )
                ));
            } else {
                ctx.status(404).json(Map.of(
                    "success", false,
                    "error", response.getError() != null ? response.getError() : "Account not found"
                ));
            }
        } catch (Exception e) {
            LOG.error("Error getting account", e);
            ctx.status(500).json(Map.of("error", e.getMessage() != null ? e.getMessage() : "Internal server error"));
        }
    }

    private static void postTransaction(Context ctx) {
        try {
            PostTransactionRequest request = ctx.bodyAsClass(PostTransactionRequest.class);
            
            String transactionId = request.id != null ? request.id : UUID.randomUUID().toString();
            
            TransactionEntry[] entries = request.entries.stream()
                .map(e -> new TransactionEntry(e.accountId, e.debitAmount, e.creditAmount))
                .toArray(TransactionEntry[]::new);

            var response = ledgerClient.postTransaction(
                transactionId,
                request.description != null ? request.description : "",
                entries
            ).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            if (response.isSuccess()) {
                ctx.status(201).json(Map.of(
                    "success", true,
                    "transactionId", transactionId,
                    "message", response.getMessage() != null ? response.getMessage() : "Transaction posted"
                ));
            } else {
                ctx.status(400).json(Map.of(
                    "success", false,
                    "error", response.getError() != null ? response.getError() : "Unknown error"
                ));
            }
        } catch (Exception e) {
            LOG.error("Error posting transaction", e);
            ctx.status(500).json(Map.of("error", e.getMessage() != null ? e.getMessage() : "Internal server error"));
        }
    }

    // Request DTOs
    public static class CreateAccountRequest {
        public String id;
        public String name;
        public String type; // ASSET, LIABILITY, EQUITY, REVENUE, EXPENSE
    }

    public static class PostTransactionRequest {
        public String id;
        public String description;
        public List<EntryRequest> entries;
    }

    public static class EntryRequest {
        public String accountId;
        public long debitAmount;
        public long creditAmount;
    }
}
