package com.exercise3.taxcalculator.service;

import com.exercise3.shared.dto.EventDto.TaxCalculationDto;
import com.exercise3.taxcalculator.config.KafkaConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

@Service
public class TaxCalculationService
{

    private static final Logger logger = LoggerFactory.getLogger(TaxCalculationService.class);

    @Autowired
    private KafkaPublisherService kafkaPublisherService;

    public String publishTaxCalculation(TaxCalculationDto dto)
    {
        logger.info("Publishing tax calculation event - Event ID: {}, Tax Number: {}, Amount: {}", 
                   dto.getEventId(), dto.getTaxNumber(), dto.getTaxAmount());
        try {
            kafkaPublisherService.publishEvent(dto, KafkaConfig.TAX_CALCULATION_TOPIC, dto.getTaxNumber());
            logger.info("Successfully published tax calculation event - Event ID: {}, Tax Number: {}", 
                       dto.getEventId(), dto.getTaxNumber());
            return dto.getEventId();
        } catch (Exception e) {
            logger.error("Failed to publish tax calculation event - Event ID: {}, Tax Number: {} - Error: {}", 
                        dto.getEventId(), dto.getTaxNumber(), e.getMessage(), e);
            throw e;
        }
    }

    public List<String> publishTaxCalculationBatch(List<TaxCalculationDto> dtos)
    {
        logger.info("Publishing batch tax calculation events - Total events: {}", dtos.size());
        List<String> results = new ArrayList<>();
        int successCount = 0;
        int failureCount = 0;
        
        for(TaxCalculationDto dto : dtos)
        {
            try
            {
                logger.debug("Publishing batch tax calculation event - Event ID: {}, Tax Number: {}, Amount: {}", 
                           dto.getEventId(), dto.getTaxNumber(), dto.getTaxAmount());
                kafkaPublisherService.publishEvent(dto, KafkaConfig.TAX_CALCULATION_BATCH_TOPIC, dto.getTaxNumber());
                results.add(dto.getEventId());
                successCount++;
                logger.debug("Successfully published batch tax calculation event - Event ID: {}", dto.getEventId());
            }
            catch(Exception e)
            {
                failureCount++;
                logger.error("Failed to publish batch tax calculation event - Event ID: {}, Tax Number: {} - Error: {}", 
                           dto.getEventId(), dto.getTaxNumber(), e.getMessage(), e);
            }
        }

        logger.info("Completed batch tax calculation publishing - Total: {}, Success: {}, Failed: {}", 
                   dtos.size(), successCount, failureCount);
        return results;
    }


}
