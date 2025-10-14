package org.nkha.exercise1.customeAnnotation.aspect;


import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.JoinPoint;
import org.aspectj.lang.annotation.AfterReturning;
import org.aspectj.lang.annotation.AfterThrowing;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.annotation.Before;
import org.nkha.exercise1.customeAnnotation.annotations.Audit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Aspect
@Component
@Slf4j
public class AuditAspect {

    private static final Logger auditLogger = LoggerFactory.getLogger(AuditAspect.class);

    //    private final AuditService auditService;


    //    public AuditAspect(AuditService auditService) {
    //        this.auditService = auditService;
    //    }
    public AuditAspect() {
    }

    @Before("@annotation(audit)")
    public void logBefore(JoinPoint joinPoint, Audit audit) {
        String eventType = audit.eventType().isEmpty() ? joinPoint.getSignature().getName() : audit.eventType();
        String description = audit.description().isEmpty() ? "Method execution" : audit.description();
        String methodName = joinPoint.getSignature().getName();
        Object[] args = joinPoint.getArgs();

        auditLogger.info("📝 Audit Event/Request Come In - Type: {} | Description: {} | Method: {} | Arguments: {}",
                eventType, description, methodName, args);
        //        auditService.logAudit(eventType, description, "STARTED", null);
    }

    @AfterReturning("@annotation(audit)")
    public void logSuccess(JoinPoint joinPoint, Audit audit) {

        String eventType = audit.eventType().isEmpty() ? joinPoint.getSignature().getName() : audit.eventType();
        String description = audit.description().isEmpty() ? "Method execution" : audit.description();
        auditLogger.info("📝 Audit Event/Request Come Out - Type: {} | Description: {}",
                eventType, description);

        //        auditService.logAudit(eventType, description, "SUCCESS", null);
    }

    @AfterThrowing(pointcut = "@annotation(audit)", throwing = "exception")
    public void logError(JoinPoint joinPoint, Audit audit, Throwable exception) {

        String eventType = audit.eventType().isEmpty() ? joinPoint.getSignature().getName() : audit.eventType();
        String description = audit.description().isEmpty() ? "Method execution" : audit.description();
        log.error("Audit Event Failed - Type: {} | Description: {} | Error: {}",
                eventType, description, exception.getMessage());
        //        auditService.logAudit(eventType, description, "ERROR", exception.getMessage());
    }
}
