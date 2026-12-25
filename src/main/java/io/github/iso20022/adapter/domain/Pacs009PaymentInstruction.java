package io.github.iso20022.adapter.domain;

import java.math.BigDecimal;
import java.time.LocalDate;

public record Pacs009PaymentInstruction(
        String bizMsgIdr,
        String msgDefIdr,
        String msgId,
        String txId,
        String endToEndId,
        BigDecimal intrBkSttlmAmt,
        String currency,
        LocalDate settlementDate,
        String debtorName,
        String creditorName,
        String debtorAgent,
        String creditorAgent,
        String instgAgt,
        String instdAgt
) {}
