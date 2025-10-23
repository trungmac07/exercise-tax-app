package com.exercise3.demo.consumer;

import com.exercise3.audit.annotation.EventAuditable;
import com.exercise3.demo.config.KafkaConfig;
import com.exercise3.demo.dto.EventDto.PersonCreateEventDto;
import com.exercise3.demo.dto.EventDto.PersonDeleteEventDto;
import com.exercise3.demo.dto.EventDto.PersonEventDto;
import com.exercise3.demo.dto.EventDto.PersonUpdateEventDto;
import com.exercise3.demo.dto.Request.CreatePersonRequestDto;
import com.exercise3.demo.dto.Request.PersonUpdateRequestDto;
import com.exercise3.demo.dto.Response.PersonResponseDto;
import com.exercise3.demo.service.PersonService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

@Component
public class PersonEventConsumer
{

    private static final Logger logger = LoggerFactory.getLogger(PersonEventConsumer.class);

    @Autowired
    private PersonService personService;

    @EventAuditable(eventType = "Consume-event")
    @RetryableTopic(
            attempts = "${app.kafka.retry.max-attempts:3}",
            backoff = @Backoff(delayExpression = "${app.kafka.retry.initial-interval-ms:1000}", multiplierExpression = "${app.kafka.retry.multiplier:2.0}"),
            dltTopicSuffix = "-dlt",
            autoCreateTopics = "true",
            kafkaTemplate = "kafkaPersonTemplate"
    )
    @KafkaListener(topics = KafkaConfig.PERSON_EVENT_TOPIC, groupId = "people-service-group", containerFactory = "personKafkaListenerContainerFactory")
    public void handlePersonEvent(@Payload PersonEventDto event,
                                  @Header(value = KafkaHeaders.KEY, required = false) String key,
                                  @Header(value = KafkaHeaders.RECEIVED_TOPIC, required = false) String topic,
                                  Acknowledgment ack)
    {
        logger.info("Received async person event - Event Type: {}, Event ID: {}, Key: {}",
                event.getEventType(), event.getEventId(), event.getKey());

        try
        {
            switch (event.getEventType())
            {
                case CREATE:
                    PersonResponseDto personCreateResponseDto = handlePersonCreateEvent((PersonCreateEventDto) event);
                    logger.info("Successfully processed async person creation - Event ID: {}, Person ID: {}, Tax Number: {}",
                            event.getEventId(), personCreateResponseDto.getId(), personCreateResponseDto.getTaxNumber());
                    break;


                case UPDATE:
                    PersonResponseDto personUpdateResponseDto = handlePersonUpdateEvent((PersonUpdateEventDto) event);
                    logger.info("Successfully processed async person update - Event ID: {}, Person ID: {}, Tax Number: {}",
                            event.getEventId(), personUpdateResponseDto.getId(), personUpdateResponseDto.getTaxNumber());
                    break;

                case DELETE:
                    handlePersonDeleteEvent((PersonDeleteEventDto) event);
                    logger.info("Successfully processed async person deletion - Event ID: {}, Person ID: {}",
                            event.getEventId(), event.getKey());
                    break;

                default:
                    logger.warn("Unknown event type: {}", event.getEventType());
            }
            ack.acknowledge();
        } catch (Exception e)
        {
            logger.error("Failed to process async person event - Event Type: {}, Event ID: {}, Key: {} - Error: {}",
                    event.getEventType(), event.getEventId(), event.getKey(), e.getMessage(), e);
            throw e;
        }
    }

    public PersonResponseDto handlePersonCreateEvent(PersonCreateEventDto personCreateEventDto)
    {
        logger.debug("Processing async person creation - Event ID: {}, Tax Number: {}", 
                   personCreateEventDto.getEventId(), personCreateEventDto.getTaxNumber());
        
        CreatePersonRequestDto createPersonRequestDto = new CreatePersonRequestDto();
        createPersonRequestDto.setFirstName(personCreateEventDto.getFirstName());
        createPersonRequestDto.setLastName(personCreateEventDto.getLastName());
        createPersonRequestDto.setDateOfBirth(personCreateEventDto.getDateOfBirth());
        createPersonRequestDto.setTaxNumber(personCreateEventDto.getTaxNumber());
        
        PersonResponseDto result = personService.createPerson(createPersonRequestDto);
        logger.debug("Completed async person creation - Event ID: {}, Person ID: {}", 
                   personCreateEventDto.getEventId(), result.getId());
        return result;
    }

    public PersonResponseDto handlePersonUpdateEvent(PersonUpdateEventDto personUpdateEventDto)
    {
        logger.debug("Processing async person update - Event ID: {}, Person ID: {}", 
                   personUpdateEventDto.getEventId(), personUpdateEventDto.getKey());
        
        PersonUpdateRequestDto personUpdateRequestDto = new PersonUpdateRequestDto();
        personUpdateRequestDto.setFirstName(personUpdateEventDto.getFirstName());
        personUpdateRequestDto.setLastName(personUpdateEventDto.getLastName());
        personUpdateRequestDto.setDateOfBirth(personUpdateEventDto.getDateOfBirth());
        
        PersonResponseDto result = personService.updatePerson(Long.valueOf(personUpdateEventDto.getKey()), personUpdateRequestDto);
        logger.debug("Completed async person update - Event ID: {}, Person ID: {}", 
                   personUpdateEventDto.getEventId(), result.getId());
        return result;
    }

    public void handlePersonDeleteEvent(PersonDeleteEventDto personDeleteEventDto)
    {
        logger.debug("Processing async person deletion - Event ID: {}, Person ID: {}", 
                   personDeleteEventDto.getEventId(), personDeleteEventDto.getKey());
        
        personService.deletePerson(Long.valueOf(personDeleteEventDto.getKey()));
        
        logger.debug("Completed async person deletion - Event ID: {}, Person ID: {}", 
                   personDeleteEventDto.getEventId(), personDeleteEventDto.getKey());
    }
}

