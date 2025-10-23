package com.exercise3.taxcalculator.service;

import com.exercise3.audit.annotation.EventAuditable;
import com.exercise3.audit.annotation.Key;

import com.exercise3.audit.annotation.Topic;
import com.exercise3.shared.dto.EventDto.TaxCalculationDto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;
import org.springframework.web.bind.annotation.GetMapping;

@Service
public class KafkaPublisherService
{
    private final Logger logger = LoggerFactory.getLogger(KafkaPublisherService.class);

    @Autowired
    private KafkaTemplate<String, TaxCalculationDto> kafkaTemplate;

    @EventAuditable(eventType = "publish-event")
    public void publishEvent(@Payload TaxCalculationDto event, @Topic String topic, @Key String key)
    {
        try
        {
            kafkaTemplate.send(topic, key, event);
            logger.info("Published tax calculation event for event ID: {}", event.getEventId());
        } catch (Exception e)
        {
            logger.error("Failed to publish event ID: {}", event.getEventId(), e);
        }
    }
}
