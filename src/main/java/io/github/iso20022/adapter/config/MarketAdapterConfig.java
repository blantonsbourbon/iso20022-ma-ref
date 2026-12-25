package io.github.iso20022.adapter.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * Configures scheduling for OutboxRelayScheduler and transient-fault Kafka error handling.
 * When PostgreSQL is down, retries with exponential backoff and halts the listener instead of
 * sweeping valid financial payments into a DLQ.
 */
@Slf4j
@Configuration
@EnableScheduling
public class MarketAdapterConfig {

    @Bean
    public CommonErrorHandler kafkaTransientErrorHandler() {
        ExponentialBackOff backOff = new ExponentialBackOff(1_000L, 2.0);
        backOff.setMaxInterval(8_000L);
        backOff.setMaxElapsedTime(30_000L);

        DefaultErrorHandler handler = new DefaultErrorHandler((record, ex) -> {
            log.error("ALERT: Exhausted transient retries on topic={} partition={} offset={}; halting listener",
                    record.topic(), record.partition(), record.offset(), ex);
            throw new IllegalStateException("Transient infrastructure failure; halting consumer container", ex);
        }, backOff);
        handler.setAckAfterHandle(false);
        return handler;
    }
}
