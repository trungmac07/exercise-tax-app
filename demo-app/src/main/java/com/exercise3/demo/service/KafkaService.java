package com.exercise3.demo.service;

import com.exercise3.audit.annotation.EventAuditable;
import com.exercise3.audit.annotation.Key;
import com.exercise3.audit.annotation.Topic;
import com.exercise3.demo.dto.EventDto.PersonEventDto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Service
public class KafkaService
{
    @Autowired
    private KafkaTemplate<String, PersonEventDto> kafkaTemplate;

    private final Logger logger = LoggerFactory.getLogger(KafkaService.class);

    @EventAuditable(eventType="Publish-event")
    public void publishEvent(@Payload PersonEventDto event, @Key String key, @Topic String topic)
    {
        try
        {
            kafkaTemplate.send(topic, key, event);
            logger.info("Published event: {} with eventId: {}",
                    event.getEventType(), event.getEventId());
        } catch (Exception e)
        {
            logger.error("Failed to publish {} for event: {}",
                    event.getEventType(), event.getEventId(), e);
        }
    }
}
