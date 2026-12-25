package io.github.iso20022.adapter.messaging;

import io.github.iso20022.adapter.exception.KafkaPublishException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(name = "market.adapter.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class CnapsKafkaProducer {

    private static final long SEND_TIMEOUT_SECONDS = 5L;

    private final KafkaTemplate<String, String> kafkaTemplate;

    @Value("${market.adapter.kafka.topics.cnaps-outgoing:market-adapter-cnaps-outgoing}")
    private String cnapsTopic;

    public void sendToCnaps(String partitionKey, String payload) {
        try {
            var result = kafkaTemplate.send(cnapsTopic, partitionKey, payload)
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.info("Sent CNAPS message key={} topic={} partition={} offset={}",
                    partitionKey, cnapsTopic,
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkaPublishException("Interrupted while sending CNAPS message key=" + partitionKey, e);
        } catch (Exception e) {
            throw new KafkaPublishException("Failed to send CNAPS message key=" + partitionKey, e);
        }
    }
}
