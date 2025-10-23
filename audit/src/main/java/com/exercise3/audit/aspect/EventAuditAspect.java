package com.exercise3.audit.aspect;

import com.exercise3.audit.annotation.EventAuditable;
import com.exercise3.audit.annotation.Key;
import com.exercise3.audit.annotation.Topic;
import com.exercise3.audit.entity.EventAuditLog;
import com.exercise3.audit.service.EventAuditService;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.lang.reflect.Parameter;


@Aspect
@Component
@Slf4j
public class EventAuditAspect {

    @Autowired
    private EventAuditService eventAuditService;

    @Around("@annotation(eventAuditable)")
    public Object eventAuditable(ProceedingJoinPoint joinPoint, EventAuditable eventAuditable) throws Throwable
    {

        MethodSignature methodSignature = (MethodSignature) joinPoint.getSignature();
        Parameter[] parameters = methodSignature.getMethod().getParameters();
        Object[] args = joinPoint.getArgs();

        String topic = null;
        String key = null;
        Object payload = null;

        for (int i = 0; i < parameters.length; i++)
        {

            if (parameters[i].isAnnotationPresent(Header.class)) {
                Header headerAnn = parameters[i].getAnnotation(Header.class);
                String headerName = headerAnn.value();
                Object headerValue = args[i];

                if (KafkaHeaders.RECEIVED_TOPIC.equals(headerName)) {
                    topic = (String) headerValue;
                }
                if (KafkaHeaders.KEY.equals(headerName)) {
                    key = (String) headerValue;
                }
            }


            if(parameters[i].isAnnotationPresent(Key.class))
            {
                key = (String) args[i];
            }

            if(parameters[i].isAnnotationPresent(Topic.class))
            {
                topic = (String) args[i];
            }

            if(parameters[i].isAnnotationPresent(Payload.class))
            {
                payload = args[i];
            }
        }

        EventAuditLog auditEvent = EventAuditLog.builder()
                .eventType(eventAuditable.eventType())
                .topic(topic)
                .key(key)
                .payload(eventAuditable.logPayload() ? (payload != null ? payload : "").toString() : "[PAYLOAD_HIDDEN]")
                .build();

        log.info("KAFKA EVENT AUDIT: Publishing to topic: {}, key: {}", topic, key);

        try {
            Object result = joinPoint.proceed();

            auditEvent.setStatus("SUCCESS");
            eventAuditService.audit(auditEvent);

            log.info("EVENT AUDIT: Successfully published to {}", topic);
            return result;

        } catch (Exception e) {
            auditEvent.setStatus("FAILED");
            auditEvent.setErrorMessage(e.getMessage());
            eventAuditService.audit(auditEvent);

            log.error("EVENT AUDIT: Failed to publish to {}: {}", topic, e.getMessage());
            throw e;
        }
    }



}
