package com.exercise3.audit.service;


import com.exercise3.audit.repository.AuditRepository;
import com.exercise3.audit.entity.AuditLog;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

@Service
@Slf4j
public class AuditService {

    @Value("${spring.application.name:unknown}")
    private String serviceName;

    @Autowired(required = false)
    private AuditRepository auditRepository;

    public void audit(AuditLog event) {
        event.setServiceName(serviceName);
        event.setTimestamp(LocalDateTime.now());

        log.info("AUDIT: {}", event);

        if(auditRepository != null) {
            log.info("SAVED AUDIT: {}", event);
            auditRepository.save(event);
        }
        else {
            log.info("AUDIT: {}", event);
        }
    }
}

