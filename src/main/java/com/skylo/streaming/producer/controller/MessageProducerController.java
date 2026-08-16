package com.skylo.streaming.producer.controller;

import com.skylo.streaming.producer.dto.MessagePublishRequest;
import com.skylo.streaming.producer.service.MessageProducerService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * Controller exposing REST endpoints for publishing messages onto Kafka.
 */
@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
@Slf4j
@Tag(name = "Message Publishing", description = "Endpoints for initiating message flows across the pipeline")
public class MessageProducerController {

    private final MessageProducerService producerService;

    /**
     * Publishes a message onto the Kafka topic.
     *
     * @param request the payload details to publish
     * @return response indicating publication confirmation
     */
    @PostMapping("/messages")
    @Operation(summary = "Publish Message", description = "Accepts a payload and pushes it to Kafka. Generates missing ID and timestamp if omitted.")
    @ApiResponses(value = {
        @ApiResponse(responseCode = "202", description = "Message accepted and published to Kafka",
                     content = @Content(mediaType = "application/json", schema = @Schema(implementation = Map.class))),
        @ApiResponse(responseCode = "400", description = "Invalid request payload supplied",
                     content = @Content)
    })
    public ResponseEntity<Map<String, String>> publishMessage(@Valid @RequestBody MessagePublishRequest request) {
        log.info("Received request to publish message with logical key: {}", request.getKey());
        
        String messageId = producerService.publish(request);
        
        Map<String, String> response = Map.of(
                "messageId", messageId,
                "status", "PUBLISHED",
                "messageKey", request.getKey()
        );
        
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }
}
