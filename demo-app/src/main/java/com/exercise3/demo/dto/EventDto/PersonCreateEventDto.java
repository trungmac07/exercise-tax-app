package com.exercise3.demo.dto.EventDto;

import lombok.Builder;
import lombok.Data;
import lombok.EqualsAndHashCode;

import java.time.LocalDate;

@EqualsAndHashCode(callSuper = true)
@Data
@Builder
public class PersonCreateEventDto extends PersonEventDto
{
    String firstName;
    String lastName;
    String taxNumber;
    LocalDate dateOfBirth;

    public PersonCreateEventDto(String firstName, String lastName, String taxNumber, LocalDate dateOfBirth)
    {
        super(EventType.CREATE);
        this.firstName = firstName;
        this.lastName = lastName;
        this.taxNumber = taxNumber;
        this.dateOfBirth = dateOfBirth;
    }

    public PersonCreateEventDto()
    {
        super(EventType.CREATE);
    }

    @Override
    public String getKey()
    {
        return null;
    }


}


