package com.exercise3.demo.dto.Response;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class PersonResponseDto
{
    Long id;
    String firstName;
    String lastName;
    String taxNumber;
    Integer age;
    Double taxDebt;
}
