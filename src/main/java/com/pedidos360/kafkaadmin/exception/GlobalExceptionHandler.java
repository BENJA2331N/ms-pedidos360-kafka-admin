package com.pedidos360.kafkaadmin.exception;

import jakarta.validation.ConstraintViolationException;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/**
 * Manejador global de errores REST para ms-pedidos360-kafka-admin.
 * Traduce errores de validación y excepciones de AdminClient de Kafka en respuestas HTTP claras.
 */
@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<Map<String, Object>> handleValidationErrors(MethodArgumentNotValidException ex) {
        Map<String, String> errores = new HashMap<>();
        ex.getBindingResult().getFieldErrors().forEach(err -> errores.put(err.getField(), err.getDefaultMessage()));
        return badRequest(errores);
    }

    @ExceptionHandler(ConstraintViolationException.class)
    public ResponseEntity<Map<String, Object>> handleConstraintViolation(ConstraintViolationException ex) {
        Map<String, String> errores = new HashMap<>();
        ex.getConstraintViolations().forEach(v -> {
            String path = v.getPropertyPath().toString();
            String campo = path.contains(".") ? path.substring(path.lastIndexOf('.') + 1) : path;
            errores.put(campo, v.getMessage());
        });
        return badRequest(errores);
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, Object>> handleIllegalArgument(IllegalArgumentException ex) {
        return badRequest(Map.of("parametro", ex.getMessage()));
    }

    @ExceptionHandler(MissingServletRequestParameterException.class)
    public ResponseEntity<Map<String, Object>> handleMissingParam(MissingServletRequestParameterException ex) {
        return badRequest(Map.of(ex.getParameterName(), "El parámetro es obligatorio"));
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<Map<String, Object>> handleUnreadable(HttpMessageNotReadableException ex) {
        return badRequest(Map.of("body", "El cuerpo de la petición debe ser un JSON válido"));
    }

    @ExceptionHandler(ExecutionException.class)
    public ResponseEntity<Map<String, Object>> handleKafkaExecution(ExecutionException ex) {
        Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
        if (cause instanceof TopicExistsException) {
            return errorResponse(HttpStatus.CONFLICT, "El tópico ya existe en Kafka", cause.getMessage());
        }
        if (cause instanceof UnknownTopicOrPartitionException || cause instanceof GroupIdNotFoundException) {
            return errorResponse(HttpStatus.NOT_FOUND, "Recurso no encontrado en Kafka", cause.getMessage());
        }
        if (cause instanceof InvalidPartitionsException
                || cause instanceof InvalidReplicationFactorException
                || cause instanceof InvalidConfigurationException) {
            return errorResponse(HttpStatus.BAD_REQUEST, "Configuración de tópico rechazada por Kafka", cause.getMessage());
        }
        if (cause instanceof TimeoutException) {
            log.error("Timeout conectando con el clúster Kafka: {}", cause.getMessage());
            return errorResponse(HttpStatus.SERVICE_UNAVAILABLE, "El broker de Apache Kafka no está disponible", cause.getMessage());
        }
        log.error("Error ejecutando operación en Kafka AdminClient: {}", cause.getMessage());
        return errorResponse(HttpStatus.BAD_GATEWAY, "Error al operar sobre Apache Kafka", cause.getMessage());
    }

    @ExceptionHandler(KafkaException.class)
    public ResponseEntity<Map<String, Object>> handleKafkaException(KafkaException ex) {
        log.error("Excepción del cliente Kafka: {}", ex.getMessage());
        return errorResponse(HttpStatus.SERVICE_UNAVAILABLE, "Apache Kafka no disponible", ex.getMessage());
    }

    @ExceptionHandler(InterruptedException.class)
    public ResponseEntity<Map<String, Object>> handleInterrupted(InterruptedException ex) {
        Thread.currentThread().interrupt();
        return errorResponse(HttpStatus.INTERNAL_SERVER_ERROR, "Operación administrativa interrumpida", ex.getMessage());
    }

    private ResponseEntity<Map<String, Object>> badRequest(Map<String, String> detalles) {
        Map<String, Object> body = new HashMap<>();
        body.put("error", "Parámetros de entrada inválidos");
        body.put("detalles", detalles);
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(body);
    }

    private ResponseEntity<Map<String, Object>> errorResponse(HttpStatus status, String error, String detalle) {
        Map<String, Object> body = new HashMap<>();
        body.put("error", error);
        body.put("detalle", detalle);
        return ResponseEntity.status(status).body(body);
    }
}
