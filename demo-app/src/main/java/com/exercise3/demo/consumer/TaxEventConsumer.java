package com.exercise3.demo.consumer;

import com.exercise3.audit.annotation.EventAuditable;
import com.exercise3.demo.config.KafkaConfig;
import com.exercise3.demo.dto.EventDto.RetryEvent;
import com.exercise3.demo.service.PersonService;
import com.exercise3.shared.dto.EventDto.TaxCalculationDto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
public class TaxEventConsumer
{

    private static final Logger logger = LoggerFactory.getLogger(TaxEventConsumer.class);

    @Autowired
    private PersonService personService;

    @Autowired
    private KafkaTemplate<String, RetryEvent> errorHandlerKafkaTemplate;

    @Value("${app.kafka.retry.max-attempts:3}")
    private final int maxRetries = 3;

    @EventAuditable(eventType = "Consume-event")
    @RetryableTopic(
            attempts = "${app.kafka.retry.max-attempts:3}",
            backoff = @Backoff(delayExpression = "${app.kafka.retry.initial-interval-ms:1000}", multiplierExpression = "${app.kafka.retry.multiplier:2.0}"),
            dltTopicSuffix = "-dlt",
            autoCreateTopics = "true",
            kafkaTemplate = "kafkaTaxCalculationTemplate"
        )
    @KafkaListener(
            topics = KafkaConfig.TAX_CALCULATION_TOPIC,
            groupId = "tax-calculation-group",
            containerFactory = "taxKafkaListenerContainerFactory"
    )
    public void handleTaxCalculationEvent(@Payload TaxCalculationDto event,
                                          @Header(value = KafkaHeaders.KEY, required = false) String key,
                                          @Header(value = KafkaHeaders.RECEIVED_TOPIC, required = false) String topic,
                                          Acknowledgment ack)
    {
        logger.info("Received tax calculation event - Event ID: {}, Tax Number: {}, Amount: {}",
                event.getEventId(), event.getTaxNumber(), event.getTaxAmount());

        try
        {
            if (event.getError() > 0)
            {
                event.setError(event.getError() - 1);
                throw new RuntimeException("Simulated runtime error");
            }
            personService.updatePersonDebt(event);
            logger.info("Successfully processed tax calculation event - Event ID: {}, Tax Number: {}, Amount: {}", 
                       event.getEventId(), event.getTaxNumber(), event.getTaxAmount());
            ack.acknowledge();
        } catch (Exception e)
        {
            logger.error("Failed to process tax calculation event - Event ID: {}, Tax Number: {}, Amount: {}, Error: {}",
                    event.getEventId(), event.getTaxNumber(), event.getTaxAmount(), e.getMessage(), e);
            throw e;
        }

    }

    @EventAuditable(eventType = "Consume-event")
    @KafkaListener(
            topics = KafkaConfig.TAX_CALCULATION_BATCH_TOPIC,
            groupId = "tax-calculation-batch-group",
            containerFactory = "taxBatchKafkaListenerContainerFactory"
    )
    public void handleTaxCalculationBatch(
            @Payload List<TaxCalculationDto> events,
            @Header(value = KafkaHeaders.KEY, required = false) String key,
            @Header(value = KafkaHeaders.RECEIVED_TOPIC, required = false) String topic,
            Acknowledgment ack
    )
    {
        logger.info("Received tax calculation batch - Total events: {}", events.size());

        for (TaxCalculationDto event : events)
        {
            if (event.getError() > 0)
            {
                event.setError(event.getError() - 1);

                throw new RuntimeException("Simulated runtime error");
            }
            personService.updatePersonDebt(event);
            logger.info(
                    "Successfully processed batch tax calculation event - Event ID: {}, Tax Number: {}, Amount: {}",
                    event.getEventId(), event.getTaxNumber(), event.getTaxAmount()
            );
        }

        ack.acknowledge();
        logger.info("Completed batch processing - Total events: {}", events.size());
    }

}

