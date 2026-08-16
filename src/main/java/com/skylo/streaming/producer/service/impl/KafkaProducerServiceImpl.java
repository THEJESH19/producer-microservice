package com.skylo.streaming.producer.service.impl;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.skylo.streaming.producer.dto.MessagePublishRequest;
import com.skylo.streaming.producer.service.MessageProducerService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.UUID;

@Service
@Slf4j
public class KafkaProducerServiceImpl implements MessageProducerService {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${ordering.mode:PER_KEY}")
    private String orderingMode;

    @Value("${ordering.topic-name:pipeline-messages}")
    private String topicName;

    public KafkaProducerServiceImpl(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @Override
    public String publish(MessagePublishRequest request) {
        String messageId = (request.getId() == null || request.getId().isBlank()) 
                ? UUID.randomUUID().toString() 
                : request.getId();
        
        Instant timestamp = (request.getTimestamp() == null) 
                ? Instant.now() 
                : request.getTimestamp();

        String kafkaKey;
        if ("STRICT_GLOBAL".equalsIgnoreCase(orderingMode)) {
            kafkaKey = null;
            log.debug("STRICT_GLOBAL mode: Null record key for message {}", messageId);
        } else {
            kafkaKey = request.getKey();
            log.debug("PER_KEY mode: Key {} for message {}", kafkaKey, messageId);
        }

        request.setId(messageId);
        request.setTimestamp(timestamp);

        String jsonPayload;
        try {
            jsonPayload = objectMapper.writeValueAsString(request);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize payload for message {}", messageId, e);
            throw new RuntimeException("Serialization failure", e);
        }

        log.info("Sending message {} with key {} to topic {}", messageId, kafkaKey, topicName);

        kafkaTemplate.send(topicName, kafkaKey, jsonPayload)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish message {}: {}", messageId, ex.getMessage(), ex);
                    } else {
                        log.info("Message {} published successfully to partition {} (offset {})",
                                messageId, result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
                    }
                });

        return messageId;
    }
}
