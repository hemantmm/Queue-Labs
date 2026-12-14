package dev.minikestra.api;

import dev.minikestra.error.BadRequestException;
import dev.minikestra.error.ConflictException;
import dev.minikestra.error.NotFoundException;
import dev.minikestra.parse.WorkflowParseException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class ApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    @ExceptionHandler(WorkflowParseException.class)
    ResponseEntity<Map<String, Object>> invalidWorkflow(WorkflowParseException exception) {
        return body(400, "Invalid workflow", exception.errors());
    }

    @ExceptionHandler(BadRequestException.class)
    ResponseEntity<Map<String, Object>> badRequest(BadRequestException exception) {
        List<String> details = exception.details().isEmpty() ? List.of(exception.getMessage()) : exception.details();
        return body(400, exception.getMessage(), details);
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    ResponseEntity<Map<String, Object>> unreadable(HttpMessageNotReadableException exception) {
        return body(400, "Request body is not valid JSON", List.of());
    }

    @ExceptionHandler(NotFoundException.class)
    ResponseEntity<Map<String, Object>> missing(NotFoundException exception) {
        return body(404, exception.getMessage(), List.of());
    }

    @ExceptionHandler(ConflictException.class)
    ResponseEntity<Map<String, Object>> conflict(ConflictException exception) {
        return body(409, exception.getMessage(), List.of());
    }

    @ExceptionHandler(DataIntegrityViolationException.class)
    ResponseEntity<Map<String, Object>> integrity(DataIntegrityViolationException exception) {
        log.warn("integrity violation", exception);
        return body(409, "Conflict with existing data", List.of());
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<Map<String, Object>> unexpected(Exception exception) {
        log.error("request failed", exception);
        return body(500, "Internal error", List.of());
    }

    private ResponseEntity<Map<String, Object>> body(int status, String error, List<String> details) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("error", error);
        payload.put("details", details);
        return ResponseEntity.status(status).body(payload);
    }
}
