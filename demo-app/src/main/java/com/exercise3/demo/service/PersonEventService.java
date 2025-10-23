package com.exercise3.demo.service;

import com.exercise3.demo.config.KafkaConfig;
import com.exercise3.demo.dto.EventDto.PersonCreateEventDto;
import com.exercise3.demo.dto.EventDto.PersonDeleteEventDto;
import com.exercise3.demo.dto.EventDto.PersonEventDto;
import com.exercise3.demo.dto.EventDto.PersonUpdateEventDto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class PersonEventService
{

    private static final Logger logger = LoggerFactory.getLogger(PersonEventService.class);

    @Autowired
    private KafkaService kafkaService;

    public String publishPersonCreated(PersonCreateEventDto personCreateEventDto)
    {
        kafkaService.publishEvent(personCreateEventDto, personCreateEventDto.getKey(), KafkaConfig.PERSON_EVENT_TOPIC);
        return personCreateEventDto.getEventId();
    }

    public String publishPersonUpdated(PersonUpdateEventDto personUpdateEventDto)
    {
        kafkaService.publishEvent(personUpdateEventDto, personUpdateEventDto.getKey(), KafkaConfig.PERSON_EVENT_TOPIC);
        return personUpdateEventDto.getEventId();
    }

    public String publishPersonDeleted(PersonDeleteEventDto personDeleteEventDto)
    {
        kafkaService.publishEvent(personDeleteEventDto, personDeleteEventDto.getKey(), KafkaConfig.PERSON_EVENT_TOPIC);
        return personDeleteEventDto.getEventId();
    }


}
