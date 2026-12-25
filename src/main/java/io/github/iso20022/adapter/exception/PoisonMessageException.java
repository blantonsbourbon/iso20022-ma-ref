package io.github.iso20022.adapter.exception;

/** Unparseable or structurally corrupt payload: isolate to exception table/DLQ and Ack. */
public class PoisonMessageException extends RuntimeException {

    public PoisonMessageException(String message) {
        super(message);
    }

    public PoisonMessageException(String message, Throwable cause) {
        super(message, cause);
    }
}
