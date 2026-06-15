package com.payments.demo;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.*;
import org.springframework.kafka.support.serializer.JsonSerializer;
import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}") private String bootstrapServers;
    @Value("${spring.kafka.producer.acks}")     private String acks;
    @Value("${spring.kafka.producer.properties.enable.idempotence}") private boolean idempotence;
    @Value("${spring.kafka.producer.properties.linger.ms}")          private int lingerMs;
    @Value("${spring.kafka.producer.properties.batch.size}")         private int batchSize;
    @Value("${spring.kafka.producer.properties.compression.type}")   private String compression;
    @Value("${spring.kafka.producer.properties.delivery.timeout.ms}")private int deliveryTimeout;
    @Value("${spring.kafka.producer.properties.retry.backoff.ms}")   private int retryBackoff;
    @Value("${spring.kafka.producer.properties.retries}")            private int retries;
    @Value("${spring.kafka.producer.properties.max.in.flight.requests.per.connection}") private int maxInFlight;

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,                  bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,               StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,             JsonSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG,                               acks);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,                 idempotence);
        props.put(ProducerConfig.RETRIES_CONFIG,                            retries);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG,                deliveryTimeout);
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG,                   retryBackoff);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION,     maxInFlight);
        props.put(ProducerConfig.LINGER_MS_CONFIG,                          lingerMs);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG,                         batchSize);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG,                   compression);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG,                      33_554_432L);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG,                       5_000);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> pf) {
        return new KafkaTemplate<>(pf);
    }
}
