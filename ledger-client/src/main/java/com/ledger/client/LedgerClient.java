package com.ledger.client;

import com.ledger.common.codec.*;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.logbuffer.Header;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableDirectByteBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.SleepingMillisIdleStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Client for interacting with the Ledger Aeron Cluster.
 * Provides async operations for account and transaction management.
 */
public class LedgerClient implements AutoCloseable, EgressListener {
    private static final Logger LOG = LoggerFactory.getLogger(LedgerClient.class);

    private final MediaDriver mediaDriver;
    private final AeronCluster aeronCluster;
    private final MutableDirectBuffer buffer = new ExpandableDirectByteBuffer(4096);
    private final AtomicLong correlationIdGenerator = new AtomicLong(0);
    private final ConcurrentHashMap<Long, CompletableFuture<LedgerResponse>> pendingRequests = new ConcurrentHashMap<>();
    private final IdleStrategy idleStrategy = new SleepingMillisIdleStrategy(1);

    // SBE Encoders
    private final MessageHeaderEncoder headerEncoder = new MessageHeaderEncoder();
    private final CreateAccountCommandEncoder createAccountEncoder = new CreateAccountCommandEncoder();
    private final PostTransactionCommandEncoder postTransactionEncoder = new PostTransactionCommandEncoder();
    private final GetAccountQueryEncoder getAccountQueryEncoder = new GetAccountQueryEncoder();

    // SBE Decoders
    private final MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();
    private final AccountCreatedEventDecoder accountCreatedDecoder = new AccountCreatedEventDecoder();
    private final TransactionPostedEventDecoder transactionPostedDecoder = new TransactionPostedEventDecoder();
    private final CommandRejectedEventDecoder commandRejectedDecoder = new CommandRejectedEventDecoder();
    private final AccountResponseDecoder accountResponseDecoder = new AccountResponseDecoder();

    private volatile boolean running = true;
    private Thread pollingThread;

    public LedgerClient(String ingressEndpoints) {
        LOG.info("Connecting to cluster at: {}", ingressEndpoints);

        this.mediaDriver = MediaDriver.launchEmbedded(
            new MediaDriver.Context()
                .threadingMode(ThreadingMode.SHARED)
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
        );

        this.aeronCluster = AeronCluster.connect(
            new AeronCluster.Context()
                .egressListener(this)
                .aeronDirectoryName(mediaDriver.aeronDirectoryName())
                .ingressChannel("aeron:udp")
                .egressChannel("aeron:udp?endpoint=localhost:0")
                .ingressEndpoints(ingressEndpoints)
        );

        // Start background polling thread
        this.pollingThread = new Thread(this::pollLoop, "ledger-client-poller");
        this.pollingThread.setDaemon(true);
        this.pollingThread.start();

        LOG.info("Connected to cluster. Session ID: {}", aeronCluster.clusterSessionId());
    }

    public static LedgerClient connect() {
        return new LedgerClient("0=localhost:9010");
    }

    private void pollLoop() {
        while (running) {
            aeronCluster.pollEgress();
            idleStrategy.idle();
        }
    }

    // ==================== Public API ====================

    /**
     * Creates a new account in the ledger.
     */
    public CompletableFuture<LedgerResponse> createAccount(String accountId, String name, String accountType) {
        long correlationId = correlationIdGenerator.incrementAndGet();
        CompletableFuture<LedgerResponse> future = new CompletableFuture<>();
        pendingRequests.put(correlationId, future);

        AccountType type = AccountType.valueOf(accountType);

        createAccountEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
            .correlationId(correlationId)
            .accountId(accountId)
            .accountType(type)
            .accountName(name);

        offer();
        return future;
    }

    /**
     * Posts a transaction with the given entries.
     * @param entries Array of [accountId, debitAmount, creditAmount] triplets
     */
    public CompletableFuture<LedgerResponse> postTransaction(String transactionId, String description, 
                                                              TransactionEntry... entries) {
        long correlationId = correlationIdGenerator.incrementAndGet();
        CompletableFuture<LedgerResponse> future = new CompletableFuture<>();
        pendingRequests.put(correlationId, future);

        postTransactionEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
            .correlationId(correlationId)
            .transactionId(transactionId)
            .timestamp(System.currentTimeMillis());

        var entriesEncoder = postTransactionEncoder.entriesCount(entries.length);
        for (TransactionEntry entry : entries) {
            entriesEncoder.next()
                .accountId(entry.accountId())
                .debitAmount(entry.debitAmount())
                .creditAmount(entry.creditAmount());
        }

        postTransactionEncoder.description(description);

        offer();
        return future;
    }

    /**
     * Gets account details by ID.
     */
    public CompletableFuture<LedgerResponse> getAccount(String accountId) {
        long correlationId = correlationIdGenerator.incrementAndGet();
        CompletableFuture<LedgerResponse> future = new CompletableFuture<>();
        pendingRequests.put(correlationId, future);

        getAccountQueryEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
            .correlationId(correlationId)
            .accountId(accountId);

        offer();
        return future;
    }

    private void offer() {
        while (aeronCluster.offer(buffer, 0, buffer.capacity()) < 0) {
            idleStrategy.idle();
            aeronCluster.pollEgress();
        }
    }

    // ==================== EgressListener Implementation ====================

    @Override
    public void onMessage(long clusterSessionId, long timestamp, DirectBuffer buffer, 
                          int offset, int length, Header header) {
        headerDecoder.wrap(buffer, offset);
        final int templateId = headerDecoder.templateId();

        switch (templateId) {
            case AccountCreatedEventDecoder.TEMPLATE_ID -> handleAccountCreated(buffer, offset);
            case TransactionPostedEventDecoder.TEMPLATE_ID -> handleTransactionPosted(buffer, offset);
            case CommandRejectedEventDecoder.TEMPLATE_ID -> handleCommandRejected(buffer, offset);
            case AccountResponseDecoder.TEMPLATE_ID -> handleAccountResponse(buffer, offset);
            default -> LOG.warn("Unknown response template: {}", templateId);
        }
    }

    private void handleAccountCreated(DirectBuffer buffer, int offset) {
        accountCreatedDecoder.wrap(buffer, offset + MessageHeaderDecoder.ENCODED_LENGTH,
            headerDecoder.blockLength(), headerDecoder.version());

        long correlationId = accountCreatedDecoder.correlationId();
        String accountId = accountCreatedDecoder.accountId();

        LedgerResponse response = new LedgerResponse(true, "Account created: " + accountId, null);
        completeRequest(correlationId, response);
    }

    private void handleTransactionPosted(DirectBuffer buffer, int offset) {
        transactionPostedDecoder.wrap(buffer, offset + MessageHeaderDecoder.ENCODED_LENGTH,
            headerDecoder.blockLength(), headerDecoder.version());

        long correlationId = transactionPostedDecoder.correlationId();
        String transactionId = transactionPostedDecoder.transactionId();

        LedgerResponse response = new LedgerResponse(true, "Transaction posted: " + transactionId, null);
        completeRequest(correlationId, response);
    }

    private void handleCommandRejected(DirectBuffer buffer, int offset) {
        commandRejectedDecoder.wrap(buffer, offset + MessageHeaderDecoder.ENCODED_LENGTH,
            headerDecoder.blockLength(), headerDecoder.version());

        long correlationId = commandRejectedDecoder.correlationId();
        String reason = commandRejectedDecoder.reason();

        LedgerResponse response = new LedgerResponse(false, null, reason);
        completeRequest(correlationId, response);
    }

    private void handleAccountResponse(DirectBuffer buffer, int offset) {
        accountResponseDecoder.wrap(buffer, offset + MessageHeaderDecoder.ENCODED_LENGTH,
            headerDecoder.blockLength(), headerDecoder.version());

        long correlationId = accountResponseDecoder.correlationId();
        boolean found = accountResponseDecoder.found() == 1;

        LedgerResponse response;
        if (found) {
            String accountId = accountResponseDecoder.accountId();
            String accountType = accountResponseDecoder.accountType().name();
            long balance = accountResponseDecoder.balance();
            String name = accountResponseDecoder.accountName();
            
            response = new LedgerResponse(true, 
                String.format("Account: %s (%s) - Balance: %d - Type: %s", name, accountId, balance, accountType),
                null);
            response.setAccountId(accountId);
            response.setAccountName(name);
            response.setAccountType(accountType);
            response.setBalance(balance);
        } else {
            response = new LedgerResponse(false, null, "Account not found");
        }
        
        completeRequest(correlationId, response);
    }

    private void completeRequest(long correlationId, LedgerResponse response) {
        CompletableFuture<LedgerResponse> future = pendingRequests.remove(correlationId);
        if (future != null) {
            future.complete(response);
        }
    }

    @Override
    public void onSessionEvent(long correlationId, long clusterSessionId, long leadershipTermId,
                                int leaderMemberId, io.aeron.cluster.codecs.EventCode code, 
                                String detail) {
        LOG.info("Session event: {} - {}", code, detail);
    }

    @Override
    public void onNewLeader(long clusterSessionId, long leadershipTermId, int leaderMemberId, String ingressEndpoints) {
        LOG.info("New leader: member={}", leaderMemberId);
    }

    @Override
    public void close() {
        running = false;
        if (pollingThread != null) {
            try {
                pollingThread.join(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        aeronCluster.close();
        mediaDriver.close();
    }

    // ==================== Response Types ====================

    public record TransactionEntry(String accountId, long debitAmount, long creditAmount) {
        public static TransactionEntry debit(String accountId, long amount) {
            return new TransactionEntry(accountId, amount, 0);
        }

        public static TransactionEntry credit(String accountId, long amount) {
            return new TransactionEntry(accountId, 0, amount);
        }
    }

    public static class LedgerResponse {
        private final boolean success;
        private final String message;
        private final String error;
        
        // Account-specific fields
        private String accountId;
        private String accountName;
        private String accountType;
        private long balance;

        public LedgerResponse(boolean success, String message, String error) {
            this.success = success;
            this.message = message;
            this.error = error;
        }

        public boolean isSuccess() { return success; }
        public String getMessage() { return message; }
        public String getError() { return error; }
        public String getAccountId() { return accountId; }
        public String getAccountName() { return accountName; }
        public String getAccountType() { return accountType; }
        public long getBalance() { return balance; }

        void setAccountId(String accountId) { this.accountId = accountId; }
        void setAccountName(String accountName) { this.accountName = accountName; }
        void setAccountType(String accountType) { this.accountType = accountType; }
        void setBalance(long balance) { this.balance = balance; }

        @Override
        public String toString() {
            return success ? message : "Error: " + error;
        }
    }
}
