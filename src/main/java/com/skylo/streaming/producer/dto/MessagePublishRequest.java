package com.skylo.streaming.producer.dto;

import jakarta.validation.constraints.NotBlank;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Data Transfer Object representing the request payload to publish a message.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class MessagePublishRequest {

    private String id;

    @NotBlank(message = "Message Key (logical key) is required")
    private String key;

    @NotBlank(message = "Payload content is required")
    private String payload;

    private Instant timestamp;
}
