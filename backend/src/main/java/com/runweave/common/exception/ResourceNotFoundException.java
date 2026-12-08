package com.runweave.common.exception;

import org.springframework.http.HttpStatus;

public class ResourceNotFoundException extends RunWeaveException {
    public ResourceNotFoundException(String message) {
        super(HttpStatus.NOT_FOUND, "not-found", message);
    }
}
