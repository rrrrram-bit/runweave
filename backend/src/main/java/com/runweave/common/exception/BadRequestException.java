package com.runweave.common.exception;

import org.springframework.http.HttpStatus;

public class BadRequestException extends RunWeaveException {
    public BadRequestException(String errorCode, String message) {
        super(HttpStatus.BAD_REQUEST, errorCode, message);
    }

    public BadRequestException(String message) {
        this("bad-request", message);
    }
}
