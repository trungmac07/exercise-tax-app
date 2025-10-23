package com.exercise3.demo.dto.EventDto;

import lombok.Builder;
import lombok.Data;
import lombok.EqualsAndHashCode;

@EqualsAndHashCode(callSuper = true)
@Data
@Builder
public class PersonDeleteEventDto extends PersonEventDto
{

    private Long id;

    public PersonDeleteEventDto(Long id)
    {
        super(EventType.DELETE);
        this.id = id;
    }

    public PersonDeleteEventDto()
    {
        super(EventType.DELETE);
    }

    @Override
    public String getKey()
    {
        return id != null ? id.toString() : null;
    }
}
