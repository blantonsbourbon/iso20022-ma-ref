package io.github.iso20022.adapter.exception;

import lombok.Getter;

/** Deterministic business validation failure: never retry; emit pacs.002 (RJCT) and Ack. */
@Getter
public class BusinessRejectionException extends RuntimeException {

    private final String rejectCode;
    private final String bizMessageId;

    public BusinessRejectionException(String rejectCode, String message, String bizMessageId) {
        super(message);
        this.rejectCode = rejectCode;
        this.bizMessageId = bizMessageId;
    }

    public BusinessRejectionException(String rejectCode, String message) {
        this(rejectCode, message, null);
    }
}
