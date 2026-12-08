package com.runweave.common.exception;

import org.springframework.http.HttpStatus;

public class ConflictException extends RunWeaveException {
    public ConflictException(String message) {
        super(HttpStatus.CONFLICT, "conflict", message);
    }
}
