package com.runweave.common.security;

/**
 * Thrown when a webhook URL or resolved IP destination violates SSRF security policy.
 */
public class SsrfBlockedException extends RuntimeException {

    public SsrfBlockedException(String message) {
        super(message);
    }

    public SsrfBlockedException(String message, Throwable cause) {
        super(message, cause);
    }
}
