package io.github.iso20022.adapter.repository;

import io.github.iso20022.adapter.domain.InternalIncomingMessage;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface InternalIncomingMessageRepository extends JpaRepository<InternalIncomingMessage, UUID> {
}
