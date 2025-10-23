package com.exercise3.taxcalculator.controller;


import com.exercise3.audit.annotation.EventAuditable;
import com.exercise3.shared.dto.EventDto.AsyncEventResponse;
import com.exercise3.shared.dto.EventDto.TaxCalculationDto;
import com.exercise3.taxcalculator.service.TaxCalculationService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.List;


@RestController
@RequestMapping("/api/v1/tax-calculation")
public class TaxCalculationController
{
    @Autowired
    private final TaxCalculationService taxCalculationService;

    Logger logger = LoggerFactory.getLogger(TaxCalculationController.class);

    public TaxCalculationController(TaxCalculationService taxCalculationService)
    {
        this.taxCalculationService = taxCalculationService;
    }

    @PostMapping
    public ResponseEntity<AsyncEventResponse> asyncTaxCalculation(@RequestBody TaxCalculationDto dto)
    {
        logger.info("Initiating tax calculation for tax number: {} with amount: {}", 
                   dto.getTaxNumber(), dto.getTaxAmount());
        try {
            String eventId = taxCalculationService.publishTaxCalculation(dto);

            AsyncEventResponse response = AsyncEventResponse.builder()
                    .eventId(eventId)
                    .message("Tax calculation event initiated")
                    .createdAt(LocalDateTime.now())
                    .build();

            logger.info("Successfully initiated tax calculation - Event ID: {}, Tax Number: {}, Amount: {}", 
                       eventId, dto.getTaxNumber(), dto.getTaxAmount());
            return ResponseEntity.accepted().body(response);
        } catch (Exception e) {
            logger.error("Failed to initiate tax calculation for tax number: {} - Error: {}", 
                        dto.getTaxNumber(), e.getMessage(), e);
            throw e;
        }
    }

    @PostMapping("/batch")
    public ResponseEntity<List<AsyncEventResponse>> asyncTaxCalculationBatch(@RequestBody List<TaxCalculationDto> dto)
    {
        logger.info("Initiating batch tax calculation for {} events", dto.size());
        try {
            List<String> eventIds = taxCalculationService.publishTaxCalculationBatch(dto);

            List<AsyncEventResponse> responses = eventIds.stream().map( eventId -> {
                        return AsyncEventResponse.builder()
                                .eventId(eventId)
                                .message("Tax calculation event initiated")
                                .createdAt(LocalDateTime.now())
                                .build();
                        }
            ).toList();

            logger.info("Successfully initiated batch tax calculation - {} events processed, {} successful", 
                       dto.size(), eventIds.size());
            return ResponseEntity.accepted().body(responses);
        } catch (Exception e) {
            logger.error("Failed to initiate batch tax calculation for {} events - Error: {}", 
                        dto.size(), e.getMessage(), e);
            throw e;
        }
    }



}
