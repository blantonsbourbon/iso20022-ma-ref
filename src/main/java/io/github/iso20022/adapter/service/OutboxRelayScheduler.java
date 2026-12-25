package io.github.iso20022.adapter.service;

import io.github.iso20022.adapter.domain.InstructionStatus;
import io.github.iso20022.adapter.domain.OutgoingMessage;
import io.github.iso20022.adapter.domain.OutgoingMessageStatus;
import io.github.iso20022.adapter.exception.KafkaPublishException;
import io.github.iso20022.adapter.messaging.CnapsKafkaProducer;
import io.github.iso20022.adapter.repository.OutgoingMessageRepository;
import io.github.iso20022.adapter.repository.SettlementInstructionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionOperations;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Single-threaded Outbox relay scheduler:
 * - Zero DB locks held during Kafka broker sync confirmation;
 * - Per-message DB commit minimizes crash-window duplicate publish to at most 1 message;
 * - Database-driven exponential backoff eliminates head-of-line blocking;
 * - Immutable cnapsMesgId guarantees end-to-end payment idempotency on crash recovery or manual replay.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxRelayScheduler {

    private final OutgoingMessageRepository outgoingRepository;
    private final SettlementInstructionRepository instructionRepository;
    private final ObjectProvider<CnapsKafkaProducer> cnapsProducerProvider;
    private final TransactionOperations transactionOperations;

    @Value("${market.adapter.outbox.batch-size:50}")
    private int batchSize;

    @Value("${market.adapter.outbox.max-retry:10}")
    private int maxRetry;

    private final AtomicBoolean wakeupRequested = new AtomicBoolean(false);

    public void signalWakeup() {
        wakeupRequested.set(true);
    }

    @Scheduled(fixedDelayString = "${market.adapter.outbox.poll-delay-ms:200}")
    public void pollAndDispatch() {
        CnapsKafkaProducer producer = cnapsProducerProvider.getIfAvailable();
        if (producer == null) {
            return;
        }
        wakeupRequested.set(false);

        List<OutgoingMessage> claimed = transactionOperations.execute(
                status -> outgoingRepository.claimPendingBatch(batchSize));
        if (claimed == null || claimed.isEmpty()) {
            return;
        }

        for (OutgoingMessage outgoing : claimed) {
            dispatchOne(producer, outgoing);
        }
    }

    private void dispatchOne(CnapsKafkaProducer producer, OutgoingMessage outgoing) {
        try {
            // 1. Synchronous Kafka broker acknowledgement outside DB transaction
            producer.sendToCnaps(outgoing.getCnapsMesgId(), outgoing.getPayload());

            // 2. Short DB transaction marking Outbox=SENT and Instruction=DISPATCHED
            transactionOperations.executeWithoutResult(status -> {
                outgoing.setStatus(OutgoingMessageStatus.SENT);
                outgoing.setSentAt(LocalDateTime.now());
                outgoing.setLockedUntil(null);
                outgoing.setLastError(null);
                outgoing.setUpdatedAt(LocalDateTime.now());
                outgoingRepository.save(outgoing);

                instructionRepository.transitionStatus(
                        outgoing.getSettlementInstructionId(),
                        InstructionStatus.OUTBOX_PENDING,
                        InstructionStatus.DISPATCHED);
            });
        } catch (KafkaPublishException e) {
            scheduleBackoffOrFail(outgoing, e);
        }
    }

    private void scheduleBackoffOrFail(OutgoingMessage outgoing, KafkaPublishException cause) {
        int nextRetry = outgoing.getRetryCount() + 1;
        transactionOperations.executeWithoutResult(status -> {
            outgoing.setRetryCount(nextRetry);
            outgoing.setLockedUntil(null);
            outgoing.setLastError(truncate(cause.getMessage(), 1000));
            outgoing.setUpdatedAt(LocalDateTime.now());

            if (nextRetry >= maxRetry) {
                outgoing.setStatus(OutgoingMessageStatus.FAILED);
                log.error("ALERT: Outgoing message id={} cnapsMesgId={} exceeded max retries ({}) -> FAILED",
                        outgoing.getId(), outgoing.getCnapsMesgId(), maxRetry, cause);
            } else {
                long backoffSeconds = Math.min(1L << Math.min(nextRetry, 6), 60L);
                long jitterNanos = ThreadLocalRandom.current().nextLong(0, 500_000_000L);
                outgoing.setNextRetryAt(LocalDateTime.now().plusSeconds(backoffSeconds).plusNanos(jitterNanos));
                log.warn("Outbox retry {}/{} scheduled for id={} in {}s",
                        nextRetry, maxRetry, outgoing.getId(), backoffSeconds);
            }
            outgoingRepository.save(outgoing);
        });
    }

    /** Safe operational replay: resets FAILED -> PENDING without ever mutating cnapsMesgId or payload. */
    public void replayFailed(UUID outgoingId, String operator) {
        transactionOperations.executeWithoutResult(status -> {
            OutgoingMessage msg = outgoingRepository.findById(outgoingId)
                    .orElseThrow(() -> new IllegalArgumentException("OutgoingMessage not found: " + outgoingId));
            if (msg.getStatus() != OutgoingMessageStatus.FAILED) {
                throw new IllegalStateException("Only FAILED messages can be replayed; current=" + msg.getStatus());
            }
            msg.setStatus(OutgoingMessageStatus.PENDING);
            msg.setRetryCount(0);
            msg.setNextRetryAt(LocalDateTime.now());
            msg.setLockedUntil(null);
            msg.setUpdatedAt(LocalDateTime.now());
            outgoingRepository.save(msg);
            log.info("Operator {} replayed outgoingId={} with immutable cnapsMesgId={}",
                    operator, outgoingId, msg.getCnapsMesgId());
        });
        signalWakeup();
    }

    private String truncate(String text, int maxLen) {
        if (text == null || text.length() <= maxLen) {
            return text;
        }
        return text.substring(0, maxLen);
    }
}
