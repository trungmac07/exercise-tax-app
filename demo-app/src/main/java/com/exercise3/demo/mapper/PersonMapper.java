package com.exercise3.demo.mapper;

import com.exercise3.demo.dto.Request.CreatePersonRequestDto;
import com.exercise3.demo.dto.Response.PersonResponseDto;
import com.exercise3.demo.entity.Person;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.Period;


@Component
public class PersonMapper
{
    public static PersonResponseDto toPersonResponseDto(Person person)
    {
        LocalDate dob = person.getDateOfBirth();
        Integer age = 0;
        if (dob != null)
        {
            age = Period.between(dob, LocalDate.now()).getYears();
        }

        PersonResponseDto dto = new PersonResponseDto();
        dto.setId(person.getId());
        dto.setFirstName(person.getFirstName());
        dto.setLastName(person.getLastName());
        dto.setTaxNumber(person.getTaxNumber());
        dto.setAge(age);
        dto.setTaxDebt(person.getTaxDebt());
        return dto;
    }

    public static Person toPerson(CreatePersonRequestDto createPersonRequestDto)
    {
        Person person = new Person();
        person.setFirstName(createPersonRequestDto.getFirstName());
        person.setLastName(createPersonRequestDto.getLastName());
        person.setTaxNumber(createPersonRequestDto.getTaxNumber());
        person.setDateOfBirth(createPersonRequestDto.getDateOfBirth());
        return person;
    }


}
