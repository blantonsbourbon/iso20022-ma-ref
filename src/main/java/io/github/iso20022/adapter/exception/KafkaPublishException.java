package io.github.iso20022.adapter.exception;

/** Transient Kafka publishing failure: retryable via Outbox backoff scheduler. */
public class KafkaPublishException extends RuntimeException {

    public KafkaPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
