package com.skylo.streaming.producer.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.skylo.streaming.producer.dto.MessagePublishRequest;
import com.skylo.streaming.producer.service.impl.KafkaProducerServiceImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@SuppressWarnings("unchecked")
class KafkaProducerServiceTest {

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private final ObjectMapper objectMapper = new ObjectMapper().findAndRegisterModules();

    private MessageProducerService service;

    @BeforeEach
    void setUp() {
        when(kafkaTemplate.send(anyString(), any(), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        service = new KafkaProducerServiceImpl(kafkaTemplate, objectMapper);
        ReflectionTestUtils.setField(service, "topicName", "pipeline-messages");
    }

    @Test
    void testPublish_StrictGlobalOrdering_SetsNullKey() {
        // Arrange
        ReflectionTestUtils.setField(service, "orderingMode", "STRICT_GLOBAL");
        MessagePublishRequest request = MessagePublishRequest.builder()
                .key("device-201")
                .payload("Global seq payload")
                .build();

        // Act
        String messageId = service.publish(request);

        // Assert
        assertThat(messageId).isNotBlank();
        // Verify null key is sent to Kafka for global ordering
        verify(kafkaTemplate).send(eq("pipeline-messages"), isNull(), anyString());
    }

    @Test
    void testPublish_PerKeyOrdering_SetsDeviceKey() {
        // Arrange
        ReflectionTestUtils.setField(service, "orderingMode", "PER_KEY");
        MessagePublishRequest request = MessagePublishRequest.builder()
                .id(UUID.randomUUID().toString())
                .key("device-202")
                .payload("Per key payload")
                .timestamp(Instant.now())
                .build();

        // Act
        String messageId = service.publish(request);

        // Assert
        assertThat(messageId).isEqualTo(request.getId());
        // Verify the device key is sent as the Kafka record key
        verify(kafkaTemplate).send(eq("pipeline-messages"), eq("device-202"), anyString());
    }
}
