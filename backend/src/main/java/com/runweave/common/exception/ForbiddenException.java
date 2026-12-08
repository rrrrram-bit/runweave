package com.runweave.common.exception;

import org.springframework.http.HttpStatus;

public class ForbiddenException extends RunWeaveException {
    public ForbiddenException(String message) {
        super(HttpStatus.FORBIDDEN, "forbidden", message);
    }
}
