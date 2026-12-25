package io.github.iso20022.adapter.repository;

import io.github.iso20022.adapter.domain.OutgoingMessage;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

public interface OutgoingMessageRepository extends JpaRepository<OutgoingMessage, UUID> {

    /**
     * Atomically claims a batch of due PENDING outbox messages with a 30s lightweight lease.
     * - Zero DB locks held during Kafka network I/O;
     * - Safe on single-pod, K8s RollingUpdate pod-overlap windows, and multi-pod scale-out.
     */
    @Query(value = """
            UPDATE outgoing_message
               SET locked_until = NOW() + INTERVAL '30 seconds',
                   updated_at   = NOW()
             WHERE id IN (
                 SELECT id
                   FROM outgoing_message
                  WHERE status = 'PENDING'
                    AND next_retry_at <= NOW()
                    AND (locked_until IS NULL OR locked_until < NOW())
                  ORDER BY created_at
                  LIMIT :batchSize
                  FOR UPDATE SKIP LOCKED
             )
            RETURNING *
            """, nativeQuery = true)
    List<OutgoingMessage> claimPendingBatch(@Param("batchSize") int batchSize);
}
