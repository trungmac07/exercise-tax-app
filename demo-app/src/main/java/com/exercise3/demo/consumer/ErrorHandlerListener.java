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
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
public class ErrorHandlerListener
{
    private final Logger logger = LoggerFactory.getLogger(ErrorHandlerListener.class);

    @Autowired
    private PersonService personService;

    @Autowired
    private KafkaTemplate<String, RetryEvent> errorHandlerKafkaTemplate;

    @Autowired
    private KafkaTemplate<String, TaxCalculationDto> taxCalculationKafkaTemplate;



    @Value("${app.kafka.retry.max-attempts:3}")
    private final Long maxAttempts = 3L;

    @EventAuditable(eventType = "Dead-letter-consume-event")
    @KafkaListener(
            topics = KafkaConfig.TAX_CALCULATION_TOPIC + "-dlt",
            groupId = "tax-calculation-group",
            containerFactory = "taxKafkaListenerContainerFactory"
    )
    public void handleDeadLetterTopic(@Payload TaxCalculationDto event,
                                      @Header(value = KafkaHeaders.KEY, required = false) String key,
                                      @Header(value = KafkaHeaders.RECEIVED_TOPIC, required = false) String topic,
                                      Acknowledgment ack)
    {

        logger.info("Received dead letter event of tax calculation event - EventId: {}, TaxNumber: {}, Error: {}",
                event.getEventId(), event.getTaxNumber(), event.getError());

        ack.acknowledge();
    }

    @EventAuditable(eventType = "Retry-consume-event")
    @KafkaListener(
            topics = KafkaConfig.TAX_CALCULATION_BATCH_TOPIC+"-retry",
            groupId = "retry-group",
            containerFactory = "errorHandlerListenerContainerFactory"
    )
    public void handleRetryTopic(@Payload RetryEvent retryEvent,
                                 @Header(value = KafkaHeaders.KEY, required = false) String key,
                                 @Header(value = KafkaHeaders.RECEIVED_TOPIC, required = false) String topic,
                                 Acknowledgment ack)
    {

        if (retryEvent.getEvent() == null)
        {
            logger.error("Retry-consume event is null");
            ack.acknowledge();
            return;
        }

        TaxCalculationDto event = retryEvent.getEvent();
        logger.info("Received retry event - EventId: {}, Attempt: {}/{}, Remaining errors: {}",
                event.getEventId(), retryEvent.getAttempts(), maxAttempts, event.getError());

        event.setError(event.getError() - 1);

        try
        {
            if(event.getError() > 0)
            {
                throw new RuntimeException("Simulated runtime error");
            }

            personService.updatePersonDebt(event);
            logger.info("Successfully processed tax calculation event - EventId: {} at attempt {}",
                    event.getEventId(), retryEvent.getAttempts());
            ack.acknowledge();
        }
        catch (Exception e)
        {
            logger.error("Retry attempt {}/{} failed for event ID {}: {}",
                    retryEvent.getAttempts(), maxAttempts, event.getEventId(), e.getMessage());

            try
            {
                if(retryEvent.getAttempts() < maxAttempts)
                {

                    retryEvent.setAttempts(retryEvent.getAttempts() + 1);
                    errorHandlerKafkaTemplate.send(
                            KafkaConfig.TAX_CALCULATION_BATCH_TOPIC + "-retry",
                            retryEvent
                    ).get();

                    logger.info("Sent event {} to retry topic, attempt {}/{}",
                            event.getEventId(), retryEvent.getAttempts(), maxAttempts);
                }
                else
                {

                    taxCalculationKafkaTemplate.send(
                            KafkaConfig.TAX_CALCULATION_TOPIC + "-dlt",
                            retryEvent.getEvent()
                    ).get();

                    logger.error("Max retries exceeded for event {}. Sent to DLT.", event.getEventId());
                }

                ack.acknowledge();

            } catch (Exception sendException)
            {
                logger.error("Failed to send event {} to retry/DLT: {}",
                        event.getEventId(), sendException.getMessage());

            }
        }
    }


}
