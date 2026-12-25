package io.github.iso20022.adapter.adapter;

import io.github.iso20022.adapter.domain.Pacs009PaymentInstruction;
import io.github.iso20022.adapter.exception.BusinessRejectionException;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.UUID;

/**
 * Converts ISO 20022 pacs.009 payment instructions into CNAPS hvps.112 fixed-header + XML payload.
 * Executed outside DB transactions to avoid holding database connections during template rendering.
 */
@Component
public class Pacs009ToHvps112MessageAdapter {

    private static final ZoneId CNAPS_ZONE = ZoneId.of("Asia/Shanghai");
    private static final DateTimeFormatter CNAPS_TIME_FMT = DateTimeFormatter.ofPattern("HHmmss");

    public boolean supports(String msgDefIdr) {
        return msgDefIdr != null && msgDefIdr.toLowerCase().startsWith("pacs.009");
    }

    public ConvertedCnapsMessage convertWithMesgId(Pacs009PaymentInstruction instr, String bizMessageId) {
        if (instr.debtorAgent() == null || instr.debtorAgent().isBlank()) {
            throw new BusinessRejectionException("NARR", "Missing DebtorAgent bank code", bizMessageId);
        }
        String mesgId = generateDeterministicMesgId();
        String payload = buildCnapsHeader(instr, mesgId, bizMessageId) + renderHvps112Body(instr, mesgId);
        return new ConvertedCnapsMessage(mesgId, payload);
    }

    private String buildCnapsHeader(Pacs009PaymentInstruction instr, String mesgId, String bizMessageId) {
        LocalDateTime now = LocalDateTime.now(CNAPS_ZONE);
        StringBuilder header = new StringBuilder();
        header.append("{H:");
        header.append("02");
        header.append(padBytes(instr.debtorAgent(), 14, bizMessageId)); // OrigSender
        header.append(padBytes("HVPS", 4, bizMessageId));               // OrigSendSystem
        header.append(padBytes("HVPS", 14, bizMessageId));              // OrigReceiver
        header.append(padBytes("HVPS", 4, bizMessageId));               // OrigReceiveSystem
        header.append(now.format(DateTimeFormatter.BASIC_ISO_DATE));    // SendDate (Asia/Shanghai)
        header.append(now.format(CNAPS_TIME_FMT));                      // SendTime (Asia/Shanghai)
        header.append(padBytes("hvps.112.001.01", 20, bizMessageId));   // MesgType
        header.append(padBytes(mesgId, 20, bizMessageId));              // MesgID
        header.append("}");
        return header.toString();
    }

    private String renderHvps112Body(Pacs009PaymentInstruction instr, String mesgId) {
        // Reference placeholder: render hvps.112.001.01 XML body with UTF-8 encoding
        return """
                <?xml version="1.0" encoding="UTF-8"?>
                <Document xmlns="urn:cnaps:std:hvps:2010:tech:xsd:hvps.112.001.01">
                  <FinInstnCdtTrf>
                    <GrpHdr><MsgId>%s</MsgId></GrpHdr>
                    <CdtTrfTxInf>
                      <PmtId><EndToEndId>%s</EndToEndId><TxId>%s</TxId></PmtId>
                      <IntrBkSttlmAmt Ccy="%s">%s</IntrBkSttlmAmt>
                    </CdtTrfTxInf>
                  </FinInstnCdtTrf>
                </Document>
                """.formatted(
                mesgId,
                escapeXml(instr.endToEndId()),
                escapeXml(instr.txId()),
                escapeXml(instr.currency()),
                instr.intrBkSttlmAmt()
        );
    }

    private String generateDeterministicMesgId() {
        String datePrefix = LocalDateTime.now(CNAPS_ZONE).format(DateTimeFormatter.BASIC_ISO_DATE);
        String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12).toUpperCase();
        return datePrefix + suffix;
    }

    /** Pads fixed-width CNAPS header fields strictly by UTF-8 byte length. */
    private String padBytes(String value, int targetByteLen, String bizMessageId) {
        String safe = value == null ? "" : value;
        byte[] bytes = safe.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > targetByteLen) {
            throw new BusinessRejectionException(
                    "FF01", "CNAPS header field exceeds " + targetByteLen + " bytes", bizMessageId);
        }
        return safe + " ".repeat(targetByteLen - bytes.length);
    }

    private String escapeXml(String value) {
        if (value == null) {
            return "";
        }
        return value.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;")
                .replace("'", "&apos;");
    }
}
