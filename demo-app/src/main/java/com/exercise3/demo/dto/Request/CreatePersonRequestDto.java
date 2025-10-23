package com.exercise3.demo.dto.Request;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDate;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class CreatePersonRequestDto
{
    String firstName;
    String lastName;
    LocalDate dateOfBirth;
    String taxNumber;

}
