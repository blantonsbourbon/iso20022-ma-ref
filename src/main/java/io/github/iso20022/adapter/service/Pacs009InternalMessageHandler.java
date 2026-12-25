package io.github.iso20022.adapter.service;

import io.github.iso20022.adapter.adapter.ConvertedCnapsMessage;
import io.github.iso20022.adapter.adapter.Pacs009ToHvps112MessageAdapter;
import io.github.iso20022.adapter.domain.*;
import io.github.iso20022.adapter.exception.BusinessRejectionException;
import io.github.iso20022.adapter.exception.PoisonMessageException;
import io.github.iso20022.adapter.repository.OutgoingMessageRepository;
import io.github.iso20022.adapter.repository.SettlementInstructionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.Optional;
import java.util.UUID;

/**
 * Two-phase handler for ISO 20022 pacs.009 -> CNAPS hvps.112 outbound payments:
 * 1. prepare(): lock-free parsing, validation & message conversion outside DB TX;
 * 2. persistInTransaction(): atomic short DB TX creating SettlementInstruction + immutable Outbox record.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class Pacs009InternalMessageHandler {

    private static final String HVPS112_MESSAGE_TYPE = "hvps.112.001.01";

    private final Pacs009Parser parser;
    private final Pacs009ToHvps112MessageAdapter messageAdapter;
    private final SettlementInstructionRepository instructionRepository;
    private final OutgoingMessageRepository outgoingRepository;
    private final FeedbackOutboxWriter feedbackOutboxWriter;

    @Value("${market.adapter.legal-entity:BANK_CN}")
    private String legalEntity;

    public PreparedPacs009 prepare(String rawPayload) {
        Pacs009PaymentInstruction instr;
        try {
            instr = parser.parse(rawPayload);
        } catch (Exception e) {
            throw new PoisonMessageException("Failed to parse pacs.009 XML payload", e);
        }

        String bizMessageId = (instr.msgId() != null && !instr.msgId().isBlank())
                ? instr.msgId()
                : instr.bizMsgIdr();
        if (bizMessageId == null || bizMessageId.isBlank()) {
            throw new PoisonMessageException("Missing both MsgId and BizMsgIdr in pacs.009");
        }
        if (instr.txId() == null || instr.txId().isBlank()) {
            throw new BusinessRejectionException("FF01", "Missing TxId in pacs.009", bizMessageId);
        }

        ConvertedCnapsMessage cnapsMessage = messageAdapter.convertWithMesgId(instr, bizMessageId);
        return new PreparedPacs009(bizMessageId, instr, cnapsMessage);
    }

    public Optional<UUID> persistInTransaction(InternalIncomingMessage incoming, PreparedPacs009 prepared) {
        Pacs009PaymentInstruction instr = prepared.instr();
        String bizMessageId = prepared.bizMessageId();

        if (instructionRepository.existsByMessageIdAndSource(bizMessageId, incoming.getSource())) {
            log.info("Duplicate pacs.009 skipped for messageId={}, source={}", bizMessageId, incoming.getSource());
            return Optional.empty();
        }

        SettlementInstruction instruction = new SettlementInstruction();
        instruction.setIncomingMessageId(incoming.getId());
        instruction.setSource(incoming.getSource());
        instruction.setMessageType(incoming.getMessageType());
        instruction.setMessageTypeCode(instr.msgDefIdr());
        instruction.setMessageId(bizMessageId);
        instruction.setTransactionId(instr.txId());
        instruction.setEndToEndId(instr.endToEndId());
        instruction.setCnapsMesgId(prepared.cnapsMessage().mesgId());
        instruction.setAmount(instr.intrBkSttlmAmt());
        instruction.setCurrency(instr.currency());
        instruction.setSettlementDate(instr.settlementDate());
        instruction.setDebtorName(instr.debtorName());
        instruction.setCreditorName(instr.creditorName());
        instruction.setSenderId(instr.instgAgt());
        instruction.setReceiverId(instr.instdAgt());
        instruction.setStatus(InstructionStatus.OUTBOX_PENDING);
        instruction.setLegalEntity(legalEntity);

        instruction = instructionRepository.save(instruction);

        OutgoingMessage outgoing = new OutgoingMessage();
        outgoing.setSettlementInstructionId(instruction.getId());
        outgoing.setDestination(MessageSource.CNAPS.name());
        outgoing.setMessageType(HVPS112_MESSAGE_TYPE);
        outgoing.setCnapsMesgId(prepared.cnapsMessage().mesgId());
        outgoing.setPayload(prepared.cnapsMessage().payload());
        outgoing.setStatus(OutgoingMessageStatus.PENDING);
        outgoing.setRetryCount(0);
        outgoing.setNextRetryAt(LocalDateTime.now());
        outgoing = outgoingRepository.save(outgoing);

        log.info("Queued hvps.112 outbox id={}, cnapsMesgId={}, txId={}",
                outgoing.getId(), outgoing.getCnapsMesgId(), instr.txId());
        return Optional.of(outgoing.getId());
    }

    public void persistRejectionInTransaction(InternalIncomingMessage incoming, BusinessRejectionException ex) {
        SettlementInstruction rejected = new SettlementInstruction();
        rejected.setIncomingMessageId(incoming.getId());
        rejected.setSource(incoming.getSource());
        rejected.setMessageType(incoming.getMessageType());
        rejected.setMessageId(ex.getBizMessageId());
        rejected.setStatus(InstructionStatus.REJECTED);
        rejected.setLegalEntity(legalEntity);
        rejected = instructionRepository.save(rejected);

        feedbackOutboxWriter.createPendingReject(rejected, ex.getRejectCode(), ex.getMessage());
    }

    public record PreparedPacs009(
            String bizMessageId,
            Pacs009PaymentInstruction instr,
            ConvertedCnapsMessage cnapsMessage
    ) {}

    public interface Pacs009Parser {
        Pacs009PaymentInstruction parse(String rawXml);
    }

    public interface FeedbackOutboxWriter {
        void createPendingReject(SettlementInstruction rejectedInstruction, String rejectCode, String reason);
    }
}
