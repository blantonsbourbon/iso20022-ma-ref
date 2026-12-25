package io.github.iso20022.adapter.service;

import io.github.iso20022.adapter.domain.InternalIncomingMessage;
import io.github.iso20022.adapter.domain.MessageSource;
import io.github.iso20022.adapter.domain.MessageStatus;
import io.github.iso20022.adapter.exception.BusinessRejectionException;
import io.github.iso20022.adapter.exception.PoisonMessageException;
import io.github.iso20022.adapter.repository.InternalIncomingMessageRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionOperations;

import java.util.Optional;
import java.util.UUID;

/**
 * Orchestrates inbound ISO 20022 messages using exception trichotomy:
 * 1. Poison pill -> persist FAILED & return normally so Kafka consumer can Ack;
 * 2. Business rejection -> atomic short TX writing REJECTED + pacs.002 (RJCT) outbox & Ack;
 * 3. Normal -> atomic short TX writing Incoming + SettlementInstruction + Outbox (unique-key idempotent);
 * 4. Transient DB error -> propagate exception (NO Ack) so Kafka DefaultErrorHandler retries/pauses.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class InternalMessageService {

    private static final String UNKNOWN_TYPE = "UNKNOWN";

    private final InternalIncomingMessageRepository incomingRepository;
    private final TransactionOperations transactionOperations;
    private final Pacs009InternalMessageHandler pacs009Handler;
    private final OutboxRelayScheduler outboxRelayScheduler;

    public void processPacs009(String rawMessage, MessageSource source, String detectedType) {
        if (detectedType == null || detectedType.isBlank()) {
            savePoisonMessage(rawMessage, source, UNKNOWN_TYPE, "Cannot detect MsgDefIdr");
            return;
        }

        Pacs009InternalMessageHandler.PreparedPacs009 prepared;
        try {
            prepared = pacs009Handler.prepare(rawMessage);
        } catch (PoisonMessageException e) {
            log.error("Poison pill message from {}: {}", source, e.getMessage(), e);
            savePoisonMessage(rawMessage, source, detectedType, e.getMessage());
            return;
        } catch (BusinessRejectionException e) {
            log.warn("Business rejection for messageId={}: {}", e.getBizMessageId(), e.getMessage());
            persistBusinessRejection(rawMessage, source, detectedType, e);
            outboxRelayScheduler.signalWakeup();
            return;
        }

        try {
            Optional<UUID> outgoingId = transactionOperations.execute(status -> {
                InternalIncomingMessage incoming = new InternalIncomingMessage();
                incoming.setSource(source);
                incoming.setMessageType(detectedType);
                incoming.setMessageId(prepared.bizMessageId());
                incoming.setRawPayload(rawMessage);
                incoming.setStatus(MessageStatus.PROCESSED);
                incoming = incomingRepository.saveAndFlush(incoming);

                return pacs009Handler.persistInTransaction(incoming, prepared);
            });

            if (outgoingId != null && outgoingId.isPresent()) {
                outboxRelayScheduler.signalWakeup();
            }
        } catch (DataIntegrityViolationException dup) {
            // Hard idempotency safety net for duplicate Kafka delivery after commit-before-ack crash
            log.info("Idempotent duplicate skipped for messageId={}, source={}",
                    prepared.bizMessageId(), source);
        }
        // Transient DB / lock exceptions intentionally propagate so Kafka listener does NOT Ack
    }

    private void persistBusinessRejection(String rawMessage, MessageSource source,
                                          String detectedType, BusinessRejectionException ex) {
        try {
            transactionOperations.executeWithoutResult(status -> {
                InternalIncomingMessage incoming = new InternalIncomingMessage();
                incoming.setSource(source);
                incoming.setMessageType(detectedType);
                incoming.setMessageId(ex.getBizMessageId());
                incoming.setRawPayload(rawMessage);
                incoming.setStatus(MessageStatus.REJECTED);
                incoming.setErrorMessage(ex.getMessage());
                incoming = incomingRepository.saveAndFlush(incoming);

                pacs009Handler.persistRejectionInTransaction(incoming, ex);
            });
        } catch (DataIntegrityViolationException dup) {
            log.info("Duplicate rejected message skipped for messageId={}", ex.getBizMessageId());
        }
    }

    private void savePoisonMessage(String rawMessage, MessageSource source, String type, String reason) {
        transactionOperations.executeWithoutResult(status -> {
            InternalIncomingMessage incoming = new InternalIncomingMessage();
            incoming.setSource(source);
            incoming.setMessageType(type);
            incoming.setMessageId("UNPARSED");
            incoming.setRawPayload(rawMessage);
            incoming.setStatus(MessageStatus.FAILED);
            incoming.setErrorMessage(reason);
            incomingRepository.save(incoming);
        });
    }
}
