package com.exercise3.demo.dto.EventDto;


import lombok.Builder;
import lombok.Data;
import lombok.EqualsAndHashCode;

import java.time.LocalDate;

@EqualsAndHashCode(callSuper = true)
@Builder
@Data
public class PersonUpdateEventDto extends PersonEventDto
{
    private Long id;
    private String firstName;
    private String lastName;
    private LocalDate dateOfBirth;

    public PersonUpdateEventDto(Long id, String firstName, String lastName, LocalDate dateOfBirth)
    {
        super(EventType.UPDATE);
        this.id = id;
        this.firstName = firstName;
        this.lastName = lastName;
        this.dateOfBirth = dateOfBirth;
    }

    public PersonUpdateEventDto()
    {
        super(EventType.UPDATE);
    }

    @Override
    public String getKey()
    {
        return id.toString();
    }
}
