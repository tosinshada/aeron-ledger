package com.ledger.indexer;

import com.ledger.common.codec.*;
import org.agrona.DirectBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * Projects ledger events from the Aeron Archive to PostgreSQL.
 */
public class EventProjector {
    private static final Logger LOG = LoggerFactory.getLogger(EventProjector.class);

    private final AccountRepository accountRepository;
    private final TransactionRepository transactionRepository;
    private final IndexerPositionRepository positionRepository;

    // SBE Decoders
    private final MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();
    private final AccountCreatedEventDecoder accountCreatedDecoder = new AccountCreatedEventDecoder();
    private final TransactionPostedEventDecoder transactionPostedDecoder = new TransactionPostedEventDecoder();

    public EventProjector(AccountRepository accountRepository,
                          TransactionRepository transactionRepository,
                          IndexerPositionRepository positionRepository) {
        this.accountRepository = accountRepository;
        this.transactionRepository = transactionRepository;
        this.positionRepository = positionRepository;
    }

    /**
     * Processes an event from the archive.
     */
    public void processEvent(DirectBuffer buffer, int offset, int length, 
                             long recordingId, long position) {
        headerDecoder.wrap(buffer, offset);
        final int templateId = headerDecoder.templateId();

        try {
            switch (templateId) {
                case AccountCreatedEventDecoder.TEMPLATE_ID -> 
                    handleAccountCreated(buffer, offset);
                case TransactionPostedEventDecoder.TEMPLATE_ID -> 
                    handleTransactionPosted(buffer, offset);
                default -> 
                    LOG.trace("Ignoring message template: {}", templateId);
            }
            
            // Update position after successful processing
            positionRepository.updatePosition(recordingId, position);
            
        } catch (SQLException e) {
            LOG.error("Failed to process event at position {}", position, e);
            // In production, implement retry logic or dead-letter queue
        }
    }

    private void handleAccountCreated(DirectBuffer buffer, int offset) throws SQLException {
        accountCreatedDecoder.wrap(buffer, offset + MessageHeaderDecoder.ENCODED_LENGTH,
            headerDecoder.blockLength(), headerDecoder.version());

        String accountId = accountCreatedDecoder.accountId();
        String accountType = accountCreatedDecoder.accountType().name();
        String accountName = accountCreatedDecoder.accountName();
        long timestamp = accountCreatedDecoder.timestamp();

        accountRepository.insert(accountId, accountName, accountType, timestamp);
        LOG.info("Indexed account: {} ({})", accountName, accountId);
    }

    private void handleTransactionPosted(DirectBuffer buffer, int offset) throws SQLException {
        transactionPostedDecoder.wrap(buffer, offset + MessageHeaderDecoder.ENCODED_LENGTH,
            headerDecoder.blockLength(), headerDecoder.version());

        LOG.info("Processing transaction: {}", transactionPostedDecoder.transactionId());

        String transactionId = transactionPostedDecoder.transactionId();
        long timestamp = transactionPostedDecoder.timestamp();
        String status = transactionPostedDecoder.status().name();
        String description = transactionPostedDecoder.description();

        List<TransactionRepository.EntryRecord> entries = new ArrayList<>();
        
        for (var entryDecoder : transactionPostedDecoder.entries()) {
            String accountId = entryDecoder.accountId();
            long debitAmount = entryDecoder.debitAmount();
            long creditAmount = entryDecoder.creditAmount();
            long newBalance = entryDecoder.newBalance();
            
            entries.add(new TransactionRepository.EntryRecord(
                accountId, debitAmount, creditAmount, newBalance));

            LOG.info("Indexing entry: {} with balance {}", accountId, newBalance);
            
            // Update account balance
            accountRepository.updateBalance(accountId, newBalance);
        }

        LOG.info("Indexing transaction: {} with {} entries", transactionId, entries.size());

        transactionRepository.insertTransaction(transactionId, description, status, timestamp, entries);
        LOG.info("Indexed transaction: {} with {} entries", transactionId, entries.size());
    }
}
