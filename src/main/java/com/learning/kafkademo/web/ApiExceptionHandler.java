package com.learning.kafkademo.web;

import com.learning.kafkademo.admin.ClusterInspectService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.Map;

/**
 * Turns Kafka failures into readable JSON instead of a stack trace in the browser.
 *
 * <p>The most common one by far, when you are starting out, is "the cluster did not answer" —
 * which almost always means {@code docker compose up} has not finished, or one of the three
 * brokers never became healthy.
 */
@RestControllerAdvice
public class ApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    @ExceptionHandler(ClusterInspectService.KafkaAdminException.class)
    public ResponseEntity<Map<String, Object>> onAdminFailure(ClusterInspectService.KafkaAdminException ex) {
        log.warn("AdminClient call failed: {}", ex.getMessage());
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(Map.of(
                "error", "cannot reach the Kafka cluster",
                "detail", String.valueOf(ex.getMessage()),
                "hint", "start it with: docker compose -f infra/docker-compose.yml up -d"));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, Object>> onBadRequest(IllegalArgumentException ex) {
        return ResponseEntity.badRequest().body(Map.of(
                "error", "bad request",
                "detail", String.valueOf(ex.getMessage())));
    }

    @ExceptionHandler(IllegalStateException.class)
    public ResponseEntity<Map<String, Object>> onSendFailure(IllegalStateException ex) {
        log.warn("producer call failed: {}", ex.getMessage());
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(Map.of(
                "error", "the send did not complete",
                "detail", String.valueOf(ex.getMessage()),
                "hint", "with acks=all and min.insync.replicas=2, this is what a cluster with "
                        + "fewer than 2 live in-sync replicas looks like — check docker ps"));
    }
}
