package com.ledger.cluster;

import com.ledger.common.codec.*;
import com.ledger.common.domain.Account;
import com.ledger.common.domain.Entry;
import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.Image;
import io.aeron.Publication;
import io.aeron.cluster.codecs.CloseReason;
import io.aeron.cluster.service.ClientSession;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredService;
import io.aeron.logbuffer.Header;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableDirectByteBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.SleepingMillisIdleStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * Aeron Cluster service implementing the banking ledger replicated state machine.
 * All state mutations happen through this service in a deterministic order.
 * Events are published to a separate channel for indexers to consume.
 */
public class LedgerClusteredService implements ClusteredService {
    private static final Logger LOG = LoggerFactory.getLogger(LedgerClusteredService.class);

    // Event publication channel for indexers
    public static final String EVENT_CHANNEL = "aeron:udp?endpoint=localhost:9020";
    public static final int EVENT_STREAM_ID = 1010;

    private final LedgerState state = new LedgerState();
    private final MutableDirectBuffer responseBuffer = new ExpandableDirectByteBuffer(4096);
    private final MutableDirectBuffer eventBuffer = new ExpandableDirectByteBuffer(4096);
    private int responseLength;
    private int eventLength;
    
    // SBE Decoders (reusable)
    private final MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();
    private final CreateAccountCommandDecoder createAccountDecoder = new CreateAccountCommandDecoder();
    private final PostTransactionCommandDecoder postTransactionDecoder = new PostTransactionCommandDecoder();
    private final GetAccountQueryDecoder getAccountQueryDecoder = new GetAccountQueryDecoder();
    
    // SBE Encoders (reusable)
    private final MessageHeaderEncoder headerEncoder = new MessageHeaderEncoder();
    private final MessageHeaderEncoder eventHeaderEncoder = new MessageHeaderEncoder();
    private final AccountCreatedEventEncoder accountCreatedEncoder = new AccountCreatedEventEncoder();
    private final AccountCreatedEventEncoder eventAccountCreatedEncoder = new AccountCreatedEventEncoder();
    private final TransactionPostedEventEncoder transactionPostedEncoder = new TransactionPostedEventEncoder();
    private final TransactionPostedEventEncoder eventTransactionPostedEncoder = new TransactionPostedEventEncoder();
    private final CommandRejectedEventEncoder commandRejectedEncoder = new CommandRejectedEventEncoder();
    private final AccountResponseEncoder accountResponseEncoder = new AccountResponseEncoder();
    private final AccountSnapshotEntryEncoder snapshotEntryEncoder = new AccountSnapshotEntryEncoder();
    private final AccountSnapshotEntryDecoder snapshotEntryDecoder = new AccountSnapshotEntryDecoder();
    private final SnapshotEndMarkerEncoder snapshotEndEncoder = new SnapshotEndMarkerEncoder();
    private final SnapshotEndMarkerDecoder snapshotEndDecoder = new SnapshotEndMarkerDecoder();

    private Cluster cluster;
    private IdleStrategy idleStrategy;
    private Publication eventPublication;

    @Override
    public void onStart(Cluster cluster, Image snapshotImage) {
        this.cluster = cluster;
        this.idleStrategy = new SleepingMillisIdleStrategy(1);
        
        // Create event publication for indexers
        Aeron aeron = cluster.aeron();
        this.eventPublication = aeron.addPublication(EVENT_CHANNEL, EVENT_STREAM_ID);
        LOG.info("Event publication created on {}", EVENT_CHANNEL);
        
        if (snapshotImage != null) {
            LOG.info("Restoring state from snapshot...");
            loadSnapshot(snapshotImage);
        }
        
        LOG.info("Ledger service started. Accounts: {}", state.getAccountCount());
    }

    @Override
    public void onSessionOpen(ClientSession session, long timestamp) {
        LOG.debug("Client session opened: {}", session.id());
    }

    @Override
    public void onSessionClose(ClientSession session, long timestamp, CloseReason closeReason) {
        LOG.debug("Client session closed: {} reason: {}", session.id(), closeReason);
    }

    @Override
    public void onSessionMessage(ClientSession session, long timestamp, DirectBuffer buffer, 
                                  int offset, int length, Header header) {
        headerDecoder.wrap(buffer, offset);
        
        final int templateId = headerDecoder.templateId();
        final int actingBlockLength = headerDecoder.blockLength();
        final int actingVersion = headerDecoder.version();
        
        switch (templateId) {
            case CreateAccountCommandDecoder.TEMPLATE_ID -> 
                handleCreateAccount(session, timestamp, buffer, offset, actingBlockLength, actingVersion);
            case PostTransactionCommandDecoder.TEMPLATE_ID -> 
                handlePostTransaction(session, timestamp, buffer, offset, actingBlockLength, actingVersion);
            case GetAccountQueryDecoder.TEMPLATE_ID -> 
                handleGetAccount(session, buffer, offset, actingBlockLength, actingVersion);
            default -> 
                LOG.warn("Unknown message template: {}", templateId);
        }
    }

    @Override
    public void onTimerEvent(long correlationId, long timestamp) {
        // No timers used in this service
    }

    @Override
    public void onTakeSnapshot(ExclusivePublication snapshotPublication) {
        LOG.info("Taking snapshot of {} accounts...", state.getAccountCount());
        
        for (Account account : state.getAllAccounts()) {
            encodeAccountSnapshot(account);
            offerToSnapshot(snapshotPublication);
        }
        
        // Write end marker
        snapshotEndEncoder.wrapAndApplyHeader(responseBuffer, 0, headerEncoder)
            .accountCount(state.getAccountCount())
            .timestamp(cluster.time());
        responseLength = MessageHeaderEncoder.ENCODED_LENGTH + snapshotEndEncoder.encodedLength();
        offerToSnapshot(snapshotPublication);
        
        LOG.info("Snapshot complete.");
    }

    @Override
    public void onRoleChange(Cluster.Role newRole) {
        LOG.info("Role changed to: {}", newRole);
    }

    @Override
    public void onTerminate(Cluster cluster) {
        LOG.info("Service terminating...");
        if (eventPublication != null) {
            eventPublication.close();
        }
    }

    // ==================== Command Handlers ====================

    private void handleCreateAccount(ClientSession session, long timestamp, DirectBuffer buffer, 
                                      int offset, int actingBlockLength, int actingVersion) {
        createAccountDecoder.wrap(buffer, offset + MessageHeaderDecoder.ENCODED_LENGTH, 
            actingBlockLength, actingVersion);
        
        long correlationId = createAccountDecoder.correlationId();
        String accountId = createAccountDecoder.accountId();
        AccountType sbeAccountType = createAccountDecoder.accountType();
        String accountName = createAccountDecoder.accountName();
        
        // Convert SBE AccountType to domain AccountType
        com.ledger.common.domain.AccountType domainType = 
            com.ledger.common.domain.AccountType.valueOf(sbeAccountType.name());
        
        Account created = state.createAccount(accountId, accountName, domainType, timestamp);
        
        if (created != null) {
            accountCreatedEncoder.wrapAndApplyHeader(responseBuffer, 0, headerEncoder)
                .correlationId(correlationId)
                .accountId(accountId)
                .accountType(sbeAccountType)
                .timestamp(timestamp)
                .accountName(accountName);
            
            responseLength = MessageHeaderEncoder.ENCODED_LENGTH + accountCreatedEncoder.encodedLength();
            sendResponse(session);
            
            // Publish event for indexers (only when LEADER)
            if (cluster.role() == Cluster.Role.LEADER) {
                eventAccountCreatedEncoder.wrapAndApplyHeader(eventBuffer, 0, eventHeaderEncoder)
                    .correlationId(correlationId)
                    .accountId(accountId)
                    .accountType(sbeAccountType)
                    .timestamp(timestamp)
                    .accountName(accountName);
                
                eventLength = MessageHeaderEncoder.ENCODED_LENGTH + eventAccountCreatedEncoder.encodedLength();
                publishEvent();
            }
            
            LOG.debug("Created account: {}", accountId);
        } else {
            // Account already exists
            sendRejection(session, correlationId, timestamp, "Account already exists: " + accountId);
        }
    }

    private void handlePostTransaction(ClientSession session, long timestamp, DirectBuffer buffer,
                                        int offset, int actingBlockLength, int actingVersion) {
        postTransactionDecoder.wrap(buffer, offset + MessageHeaderDecoder.ENCODED_LENGTH,
            actingBlockLength, actingVersion);
        
        long correlationId = postTransactionDecoder.correlationId();
        String transactionId = postTransactionDecoder.transactionId();
        long txTimestamp = postTransactionDecoder.timestamp();
        
        // Parse entries
        List<Entry> entries = new ArrayList<>();
        for (PostTransactionCommandDecoder.EntriesDecoder entriesDecoder : postTransactionDecoder.entries()) {
            String accountId = entriesDecoder.accountId();
            long debit = entriesDecoder.debitAmount();
            long credit = entriesDecoder.creditAmount();
            
            if (debit > 0) {
                entries.add(Entry.debit(accountId, debit));
            } else if (credit > 0) {
                entries.add(Entry.credit(accountId, credit));
            }
        }
        
        String description = postTransactionDecoder.description();
        
        // Post transaction
        LedgerState.PostTransactionResult result = 
            state.postTransaction(transactionId, txTimestamp, description, entries);
        
        if (result.isSuccess()) {
            var tx = result.getTransaction();
            
            transactionPostedEncoder.wrapAndApplyHeader(responseBuffer, 0, headerEncoder)
                .correlationId(correlationId)
                .transactionId(transactionId)
                .timestamp(txTimestamp)
                .status(TransactionStatus.POSTED);
            
            var entriesEncoder = transactionPostedEncoder.entriesCount(tx.getEntries().size());
            for (Entry entry : tx.getEntries()) {
                entriesEncoder.next()
                    .accountId(entry.getAccountId())
                    .debitAmount(entry.getDebitAmount())
                    .creditAmount(entry.getCreditAmount())
                    .newBalance(entry.getNewBalance());
            }
            transactionPostedEncoder.description(description);
            responseLength = MessageHeaderEncoder.ENCODED_LENGTH + transactionPostedEncoder.encodedLength();
            sendResponse(session);
            
            // Publish event for indexers (only when LEADER)
            if (cluster.role() == Cluster.Role.LEADER) {
                eventTransactionPostedEncoder.wrapAndApplyHeader(eventBuffer, 0, eventHeaderEncoder)
                    .correlationId(correlationId)
                    .transactionId(transactionId)
                    .timestamp(txTimestamp)
                    .status(TransactionStatus.POSTED);
                
                var eventEntriesEncoder = eventTransactionPostedEncoder.entriesCount(tx.getEntries().size());
                for (Entry entry : tx.getEntries()) {
                    eventEntriesEncoder.next()
                        .accountId(entry.getAccountId())
                        .debitAmount(entry.getDebitAmount())
                        .creditAmount(entry.getCreditAmount())
                        .newBalance(entry.getNewBalance());
                }
                eventTransactionPostedEncoder.description(description);
                eventLength = MessageHeaderEncoder.ENCODED_LENGTH + eventTransactionPostedEncoder.encodedLength();
                publishEvent();
            }
            
            LOG.debug("Posted transaction: {}", transactionId);
        } else {
            sendRejection(session, correlationId, timestamp, result.getRejectionReason());
        }
    }

    private void handleGetAccount(ClientSession session, DirectBuffer buffer,
                                   int offset, int actingBlockLength, int actingVersion) {
        getAccountQueryDecoder.wrap(buffer, offset + MessageHeaderDecoder.ENCODED_LENGTH,
            actingBlockLength, actingVersion);
        
        long correlationId = getAccountQueryDecoder.correlationId();
        String accountId = getAccountQueryDecoder.accountId();
        
        Account account = state.getAccount(accountId);
        
        accountResponseEncoder.wrapAndApplyHeader(responseBuffer, 0, headerEncoder)
            .correlationId(correlationId);
        
        if (account != null) {
            accountResponseEncoder
                .accountId(account.getId())
                .accountType(AccountType.valueOf(account.getType().name()))
                .balance(account.getBalance())
                .found((short) 1)
                .accountName(account.getName());
        } else {
            accountResponseEncoder
                .accountId(accountId)
                .accountType(AccountType.ASSET)
                .balance(0)
                .found((short) 0)
                .accountName("");
        }
        
        responseLength = MessageHeaderEncoder.ENCODED_LENGTH + accountResponseEncoder.encodedLength();
        sendResponse(session);
    }

    // ==================== Helper Methods ====================

    private void sendRejection(ClientSession session, long correlationId, long timestamp, String reason) {
        commandRejectedEncoder.wrapAndApplyHeader(responseBuffer, 0, headerEncoder)
            .correlationId(correlationId)
            .timestamp(timestamp)
            .reason(reason);
        responseLength = MessageHeaderEncoder.ENCODED_LENGTH + commandRejectedEncoder.encodedLength();
        sendResponse(session);
        LOG.debug("Rejected command: {}", reason);
    }

    private void sendResponse(ClientSession session) {
        while (session.offer(responseBuffer, 0, responseLength) < 0) {
            idleStrategy.idle();
        }
    }

    private void publishEvent() {
        if (eventPublication != null && eventPublication.isConnected()) {
            int attempts = 0;
            while (eventPublication.offer(eventBuffer, 0, eventLength) < 0) {
                idleStrategy.idle();
                if (++attempts > 100) {
                    LOG.warn("Failed to publish event after {} attempts", attempts);
                    break;
                }
            }
        }
    }

    private void offerToSnapshot(ExclusivePublication publication) {
        while (publication.offer(responseBuffer, 0, responseLength) < 0) {
            idleStrategy.idle();
        }
    }

    private void encodeAccountSnapshot(Account account) {
        snapshotEntryEncoder.wrapAndApplyHeader(responseBuffer, 0, headerEncoder)
            .accountId(account.getId())
            .accountType(AccountType.valueOf(account.getType().name()))
            .balance(account.getBalance())
            .createdAt(account.getCreatedAt())
            .accountName(account.getName());
        responseLength = MessageHeaderEncoder.ENCODED_LENGTH + snapshotEntryEncoder.encodedLength();
    }

    private void loadSnapshot(Image snapshotImage) {
        state.clear();
        
        snapshotImage.poll((buffer, offset, length, header) -> {
            headerDecoder.wrap(buffer, offset);
            
            if (headerDecoder.templateId() == AccountSnapshotEntryDecoder.TEMPLATE_ID) {
                snapshotEntryDecoder.wrap(buffer, offset + MessageHeaderDecoder.ENCODED_LENGTH,
                    headerDecoder.blockLength(), headerDecoder.version());
                
                String accountId = snapshotEntryDecoder.accountId();
                AccountType sbeType = snapshotEntryDecoder.accountType();
                long balance = snapshotEntryDecoder.balance();
                long createdAt = snapshotEntryDecoder.createdAt();
                String name = snapshotEntryDecoder.accountName();
                
                Account account = new Account(
                    accountId, 
                    name, 
                    com.ledger.common.domain.AccountType.valueOf(sbeType.name()),
                    createdAt, 
                    balance
                );
                state.restoreAccount(account);
            } else if (headerDecoder.templateId() == SnapshotEndMarkerDecoder.TEMPLATE_ID) {
                snapshotEndDecoder.wrap(buffer, offset + MessageHeaderDecoder.ENCODED_LENGTH,
                    headerDecoder.blockLength(), headerDecoder.version());
                LOG.info("Snapshot loaded: {} accounts", snapshotEndDecoder.accountCount());
            }
        }, Integer.MAX_VALUE);
    }
}
