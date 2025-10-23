package com.exercise3.demo.dto.Request;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class PersonFilterDto
{
    private Integer ageGreaterThan;
    private Integer ageLessThan;
    private Integer ageEqualTo;

    private String nameStartsWith;
    private String nameEndsWith;
}
