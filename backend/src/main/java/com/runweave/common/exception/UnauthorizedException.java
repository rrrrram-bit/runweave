package com.runweave.common.exception;

import org.springframework.http.HttpStatus;

public class UnauthorizedException extends RunWeaveException {
    public UnauthorizedException(String message) {
        super(HttpStatus.UNAUTHORIZED, "unauthorized", message);
    }
}
