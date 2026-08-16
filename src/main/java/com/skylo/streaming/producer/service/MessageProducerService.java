package com.skylo.streaming.producer.service;

import com.skylo.streaming.producer.dto.MessagePublishRequest;

/**
 * Service interface defining message publication operations.
 */
public interface MessageProducerService {

    /**
     * Publishes a message to the messaging broker.
     *
     * @param request the publish request details
     * @return the published message ID
     */
    String publish(MessagePublishRequest request);
}
