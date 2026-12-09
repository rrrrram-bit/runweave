package com.runweave.worker.handler;

/**
 * Thrown when a job payload fails handler-specific structural or semantic validation.
 */
public class InvalidJobPayloadException extends RuntimeException {

    public InvalidJobPayloadException(String message) {
        super(message);
    }

    public InvalidJobPayloadException(String message, Throwable cause) {
        super(message, cause);
    }
}

