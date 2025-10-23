package com.exercise3.shared.dto.EventDto;


import lombok.Data;
import lombok.Value;

import java.util.UUID;

@Data
public class TaxCalculationDto
{
    private String eventId;
    private Double taxAmount;
    private String taxNumber;
    private Integer error;

    public TaxCalculationDto()
    {
        if (eventId == null)
        {
            eventId = UUID.randomUUID().toString();
        }
        error = 0;
    }

    public TaxCalculationDto(String taxNumber, Double taxAmount)
    {
        if (eventId == null)
        {
            eventId = UUID.randomUUID().toString();
        }
        this.taxNumber = taxNumber;
        this.taxAmount = taxAmount;
        this.error = 0;
    }

    public TaxCalculationDto(String taxNumber, Double taxAmount, Integer error)
    {
        if (eventId == null)
        {
            eventId = UUID.randomUUID().toString();
        }
        this.taxNumber = taxNumber;
        this.taxAmount = taxAmount;
        this.error = error;
    }

}
