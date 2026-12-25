package io.github.iso20022.adapter.domain;

public enum InstructionStatus {
    OPEN,
    OUTBOX_PENDING,
    DISPATCHED,
    SETTLED,
    REJECTED,
    CANCELLED,
    AMBIGUOUS
}
