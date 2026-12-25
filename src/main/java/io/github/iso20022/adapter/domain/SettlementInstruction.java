package io.github.iso20022.adapter.domain;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.UUID;

@Getter
@Setter
@Entity
@Table(name = "settlement_instruction")
public class SettlementInstruction {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "incoming_message_id", nullable = false)
    private UUID incomingMessageId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private MessageSource source;

    @Column(name = "message_type", nullable = false, length = 64)
    private String messageType;

    @Column(name = "message_type_code", length = 64)
    private String messageTypeCode;

    @Column(name = "message_id", nullable = false, length = 128)
    private String messageId;

    @Column(name = "transaction_id", length = 128)
    private String transactionId;

    @Column(name = "end_to_end_id", length = 128)
    private String endToEndId;

    @Column(name = "cnaps_mesg_id", length = 64)
    private String cnapsMesgId;

    @Column(precision = 20, scale = 4)
    private BigDecimal amount;

    @Column(length = 8)
    private String currency;

    @Column(name = "settlement_date")
    private LocalDate settlementDate;

    @Column(name = "debtor_name", length = 256)
    private String debtorName;

    @Column(name = "creditor_name", length = 256)
    private String creditorName;

    @Column(name = "sender_id", length = 64)
    private String senderId;

    @Column(name = "receiver_id", length = 64)
    private String receiverId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private InstructionStatus status;

    @Column(name = "legal_entity", nullable = false, length = 32)
    private String legalEntity;

    @Version
    @Column(nullable = false)
    private Long version;

    @Column(name = "created_at", nullable = false)
    private LocalDateTime createdAt = LocalDateTime.now();

    @Column(name = "updated_at", nullable = false)
    private LocalDateTime updatedAt = LocalDateTime.now();
}
