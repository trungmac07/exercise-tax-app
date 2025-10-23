package com.exercise3.demo.dto.Request;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDate;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class PersonUpdateRequestDto
{
    private String firstName;
    private String lastName;
    private LocalDate dateOfBirth;


}
