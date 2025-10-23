package com.exercise3.audit.aspect;

import com.exercise3.audit.annotation.Auditable;
import com.exercise3.audit.entity.AuditLog;
import com.exercise3.audit.service.AuditService;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.annotation.*;

import java.lang.reflect.Method;
import java.util.Arrays;


@Aspect
@Component
@Slf4j
public class AuditAspect
{

    @Autowired
    private AuditService auditService;

    @Around("@annotation(auditable)")
    public Object audit(ProceedingJoinPoint joinPoint, Auditable auditable) throws Throwable
    {
        long startTime = System.currentTimeMillis();

        String methodName = joinPoint.getSignature().getName();
        String requestBody = auditable.logRequest() ? getRequestBody(joinPoint) : null;
        String endpoint = getEndpoint(joinPoint);
        log.info("AUDIT INFO: {} {} {}", methodName, endpoint, requestBody);

        Object result = null;
        String status = "SUCCESS";

        try
        {
            result = joinPoint.proceed();
            return result;
        } catch (Exception e)
        {
            status = "ERROR";
            throw e;
        } finally
        {
            long executionTime = System.currentTimeMillis() - startTime;
            String responseBody = auditable.logResponse() ? getResponseBody(result) : null;

            AuditLog event = AuditLog.builder()
                    .method(methodName)
                    .requestBody(requestBody)
                    .responseBody(responseBody)
                    .executionTime(executionTime)
                    .status(status)
                    .endpoint(endpoint)
                    .build();

            auditService.audit(event);
        }
    }

    private String getRequestBody(ProceedingJoinPoint joinPoint)
    {
        Object[] args = joinPoint.getArgs();
        return args != null ? Arrays.toString(args) : "";
    }

    private String getResponseBody(Object result)
    {
        return result != null ? result.toString() : null;
    }

    private String getEndpoint(ProceedingJoinPoint joinPoint)
    {
        MethodSignature signature = (MethodSignature) joinPoint.getSignature();
        Method method = signature.getMethod();

        if (method.isAnnotationPresent(GetMapping.class))
        {
            GetMapping mapping = method.getAnnotation(GetMapping.class);
            String[] paths = mapping.value().length > 0 ? mapping.value() : mapping.path();
            String path = paths.length > 0 ? paths[0] : "";
            return "GET " + path;
        }

        if (method.isAnnotationPresent(PostMapping.class))
        {
            PostMapping mapping = method.getAnnotation(PostMapping.class);
            String[] paths = mapping.value().length > 0 ? mapping.value() : mapping.path();
            String path = paths.length > 0 ? paths[0] : "";
            return "POST " + path;
        }

        if (method.isAnnotationPresent(PutMapping.class))
        {
            PutMapping mapping = method.getAnnotation(PutMapping.class);
            String[] paths = mapping.value().length > 0 ? mapping.value() : mapping.path();
            String path = paths.length > 0 ? paths[0] : "";
            return "PUT " + path;
        }

        if (method.isAnnotationPresent(DeleteMapping.class))
        {
            DeleteMapping mapping = method.getAnnotation(DeleteMapping.class);
            String[] paths = mapping.value().length > 0 ? mapping.value() : mapping.path();
            String path = paths.length > 0 ? paths[0] : "";
            return "DELETE " + path;
        }

        if (method.isAnnotationPresent(PatchMapping.class))
        {
            PatchMapping mapping = method.getAnnotation(PatchMapping.class);
            String[] paths = mapping.value().length > 0 ? mapping.value() : mapping.path();
            String path = paths.length > 0 ? paths[0] : "";
            return "PATCH " + path;
        }

        if (method.isAnnotationPresent(RequestMapping.class))
        {
            RequestMapping mapping = method.getAnnotation(RequestMapping.class);
            String[] paths = mapping.value().length > 0 ? mapping.value() : mapping.path();
            String path = paths.length > 0 ? paths[0] : "";

            RequestMethod[] methods = mapping.method();
            String httpMethod = methods.length > 0 ? methods[0].name() : "REQUEST";

            return httpMethod + " " + path;
        }

        return "UNKNOWN";
    }
}
