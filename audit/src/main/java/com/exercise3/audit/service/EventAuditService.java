package com.exercise3.audit.service;


import com.exercise3.audit.entity.EventAuditLog;
import com.exercise3.audit.repository.EventAuditRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

@Service
@Slf4j
public class EventAuditService
{

    @Value("${spring.application.name:unknown}")
    private String serviceName;

    @Autowired(required = false)
    private EventAuditRepository eventAuditRepository;

    public void audit(EventAuditLog event)
    {
        event.setServiceName(serviceName);
        event.setTimestamp(LocalDateTime.now());

        log.info("AUDIT: {}", event);

        if(eventAuditRepository != null) {
            log.info("SAVED AUDIT: {}", event);
            eventAuditRepository.save(event);
        }
        else {
            log.info("AUDIT: {}", event);
        }
    }
}

