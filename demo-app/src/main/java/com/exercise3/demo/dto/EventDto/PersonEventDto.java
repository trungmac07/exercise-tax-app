package com.exercise3.demo.dto.EventDto;


import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import lombok.Data;

import java.util.UUID;

@Data
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "eventType", include = JsonTypeInfo.As.PROPERTY)
@JsonSubTypes({
        @JsonSubTypes.Type(value = PersonCreateEventDto.class, name = "CREATE"),
        @JsonSubTypes.Type(value = PersonUpdateEventDto.class, name = "UPDATE"),
        @JsonSubTypes.Type(value = PersonDeleteEventDto.class, name = "DELETE")
})
public abstract class PersonEventDto
{

    @JsonProperty("eventType")
    protected final EventType eventType;
    protected String eventId;


    public PersonEventDto(EventType eventType)
    {
        if (eventId == null)
        {
            eventId = UUID.randomUUID().toString();
        }
        this.eventType = eventType;
    }

    public PersonEventDto()
    {
        this(null);
    }

    public abstract String getKey();

    public enum EventType
    {
        CREATE, UPDATE, DELETE
    }
}

