package io.github.iso20022.adapter.repository;

import io.github.iso20022.adapter.domain.InstructionStatus;
import io.github.iso20022.adapter.domain.MessageSource;
import io.github.iso20022.adapter.domain.SettlementInstruction;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.UUID;

public interface SettlementInstructionRepository extends JpaRepository<SettlementInstruction, UUID> {

    boolean existsByMessageIdAndSource(String messageId, MessageSource source);

    @Modifying
    @Query("""
            UPDATE SettlementInstruction i
               SET i.status = :toStatus,
                   i.updatedAt = CURRENT_TIMESTAMP
             WHERE i.id = :id
               AND i.status = :fromStatus
            """)
    int transitionStatus(@Param("id") UUID id,
                         @Param("fromStatus") InstructionStatus fromStatus,
                         @Param("toStatus") InstructionStatus toStatus);
}
