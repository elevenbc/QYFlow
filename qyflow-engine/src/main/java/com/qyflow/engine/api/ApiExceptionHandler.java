package com.qyflow.engine.api;

import com.qyflow.engine.graph.GraphCompiler;
import org.springframework.http.*;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.*;
import java.util.*;
import java.util.concurrent.RejectedExecutionException;

@RestControllerAdvice
public class ApiExceptionHandler {
    public record ErrorBody(String code, String message, List<String> errors) {}
    @ExceptionHandler(RejectedExecutionException.class)
    public ResponseEntity<ErrorBody> saturated() {
        return error(HttpStatus.SERVICE_UNAVAILABLE, "ENGINE_BUSY", "Engine capacity is exhausted. Retry shortly.", List.of());
    }
    @ExceptionHandler(NoSuchElementException.class)
    public ResponseEntity<ErrorBody> missing(NoSuchElementException ex) {
        return error(HttpStatus.NOT_FOUND, "NOT_FOUND", ex.getMessage(), List.of());
    }
    @ExceptionHandler(GraphCompiler.ValidationException.class)
    public ResponseEntity<ErrorBody> invalidGraph(GraphCompiler.ValidationException ex) {
        return error(HttpStatus.BAD_REQUEST, "INVALID_GRAPH", ex.getMessage(), ex.errors());
    }
    @ExceptionHandler({IllegalArgumentException.class, HttpMessageNotReadableException.class})
    public ResponseEntity<ErrorBody> invalid(Exception ex) {
        String message = ex instanceof HttpMessageNotReadableException ? "Malformed request JSON" : ex.getMessage();
        return error(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", message, List.of());
    }
    private ResponseEntity<ErrorBody> error(HttpStatus status, String code, String message, List<String> errors) {
        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON).body(new ErrorBody(code, message, errors));
    }
}

