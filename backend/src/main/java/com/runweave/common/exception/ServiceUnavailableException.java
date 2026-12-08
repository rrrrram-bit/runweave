package com.runweave.common.exception;

import org.springframework.http.HttpStatus;

public class ServiceUnavailableException extends RunWeaveException {
    public ServiceUnavailableException(String message) {
        super(HttpStatus.SERVICE_UNAVAILABLE, "service-unavailable", message);
    }
}
