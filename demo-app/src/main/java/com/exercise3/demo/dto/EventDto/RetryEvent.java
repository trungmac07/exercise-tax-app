package com.exercise3.demo.dto.EventDto;

import com.exercise3.shared.dto.EventDto.TaxCalculationDto;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class RetryEvent
{
    TaxCalculationDto event;
    Integer attempts;
}
