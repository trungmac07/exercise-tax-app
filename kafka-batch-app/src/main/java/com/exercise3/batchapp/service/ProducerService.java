package com.exercise3.batchapp.service;

import com.exercise3.batchapp.config.KafkaConfig;
import com.exercise3.audit.annotation.Auditable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class ProducerService
{

    private static final Logger logger = LoggerFactory.getLogger(ProducerService.class);

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    public void publishEvent(String event)
    {
        try
        {
            kafkaTemplate.send(KafkaConfig.TOPIC_NAME, event, event);
            logger.info("Batch producer published event: {}", event);
        } catch (Exception e)
        {
            logger.error("Batch producer failed to publish event: {}", e.toString());
        }
    }
}



