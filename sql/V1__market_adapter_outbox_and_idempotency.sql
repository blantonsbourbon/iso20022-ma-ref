-- ============================================================================
-- ISO 20022 <-> CNAPS Market Adapter Core Schema (PostgreSQL 15+)
-- Focus: Hard Idempotency, Deterministic CNAPS MsgId, Optimistic Locking,
--        and Crash-Safe Transactional Outbox (Single & Multi-Instance Safe)
-- ============================================================================

CREATE TABLE IF NOT EXISTS internal_incoming_message (
    id            UUID PRIMARY KEY,
    source        VARCHAR(32)  NOT NULL, -- e.g. SEC_CORE, CASH_CORE
    message_type  VARCHAR(64)  NOT NULL, -- e.g. pacs.009.001.08
    message_id    VARCHAR(128) NOT NULL, -- BizMsgIdr / MsgId, or 'UNPARSED' for poison pills
    raw_payload   TEXT         NOT NULL,
    status        VARCHAR(32)  NOT NULL, -- PROCESSED, REJECTED, FAILED
    error_message TEXT,
    created_at    TIMESTAMP    NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMP    NOT NULL DEFAULT NOW()
);

-- Partial unique index: enforces inbound idempotency while allowing multiple UNPARSED poison records
CREATE UNIQUE INDEX IF NOT EXISTS uk_internal_incoming_source_msgid
    ON internal_incoming_message (source, message_id)
    WHERE message_id IS NOT NULL AND message_id <> 'UNPARSED';

CREATE TABLE IF NOT EXISTS settlement_instruction (
    id                  UUID PRIMARY KEY,
    incoming_message_id UUID           NOT NULL REFERENCES internal_incoming_message (id),
    source              VARCHAR(32)    NOT NULL,
    message_type        VARCHAR(64)    NOT NULL,
    message_type_code   VARCHAR(64),
    message_id          VARCHAR(128)   NOT NULL,
    transaction_id      VARCHAR(128),
    end_to_end_id       VARCHAR(128),
    cnaps_mesg_id       VARCHAR(64),             -- Deterministic CNAPS MsgId for saps.604 matching & idempotency
    amount              NUMERIC(20, 4),
    currency            VARCHAR(8),
    settlement_date     DATE,
    debtor_name         VARCHAR(256),
    creditor_name       VARCHAR(256),
    sender_id           VARCHAR(64),
    receiver_id         VARCHAR(64),
    status              VARCHAR(32)    NOT NULL, -- OPEN, OUTBOX_PENDING, DISPATCHED, SETTLED, REJECTED, CANCELLED, AMBIGUOUS
    legal_entity        VARCHAR(32)    NOT NULL,
    version             BIGINT         NOT NULL DEFAULT 0, -- JPA @Version optimistic lock
    created_at          TIMESTAMP      NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMP      NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS uk_settlement_instruction_source_msgid
    ON settlement_instruction (source, message_id);

CREATE UNIQUE INDEX IF NOT EXISTS uk_settlement_instruction_cnaps_mesg_id
    ON settlement_instruction (cnaps_mesg_id)
    WHERE cnaps_mesg_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_settlement_instruction_match_lookup
    ON settlement_instruction (status, settlement_date, currency, amount);

CREATE TABLE IF NOT EXISTS outgoing_message (
    id                        UUID PRIMARY KEY,
    settlement_instruction_id UUID         NOT NULL REFERENCES settlement_instruction (id),
    destination               VARCHAR(32)  NOT NULL, -- CNAPS
    message_type              VARCHAR(64)  NOT NULL, -- e.g. hvps.112.001.01
    cnaps_mesg_id             VARCHAR(64)  NOT NULL, -- Immutable across crash retries & manual replays
    payload                   TEXT         NOT NULL, -- Immutable pre-rendered CNAPS header + XML body
    status                    VARCHAR(32)  NOT NULL, -- PENDING, SENT, FAILED
    retry_count               INT          NOT NULL DEFAULT 0,
    next_retry_at             TIMESTAMP    NOT NULL DEFAULT NOW(),
    locked_until              TIMESTAMP,             -- Lightweight lease for RollingUpdate / multi-instance safety
    last_error                TEXT,
    sent_at                   TIMESTAMP,
    created_at                TIMESTAMP    NOT NULL DEFAULT NOW(),
    updated_at                TIMESTAMP    NOT NULL DEFAULT NOW()
);

-- Hard guarantee: at most ONE CNAPS payment instruction per settlement instruction
CREATE UNIQUE INDEX IF NOT EXISTS uk_outgoing_instruction_id
    ON outgoing_message (settlement_instruction_id);

CREATE UNIQUE INDEX IF NOT EXISTS uk_outgoing_cnaps_mesg_id
    ON outgoing_message (cnaps_mesg_id);

CREATE INDEX IF NOT EXISTS idx_outgoing_pending_poll
    ON outgoing_message (status, next_retry_at, locked_until, created_at)
    WHERE status = 'PENDING';
