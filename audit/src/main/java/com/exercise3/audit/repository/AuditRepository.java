package com.exercise3.audit.repository;

import com.exercise3.audit.entity.AuditLog;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface AuditRepository extends JpaRepository<AuditLog, Long>
{

    List<AuditLog> findByServiceName(String serviceName);
}
