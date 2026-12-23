package com.runweave.worker.handler.webhook;

import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.io.ModalCloseable;

import java.io.IOException;
import java.io.InputStream;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Reads HTTP webhook responses with strict aggregate header-byte and response-body limits,
 * discarding body content and retaining only safe allowlisted response headers.
 */
public final class WebhookResponseReader {

    private static final Set<String> SAFE_RESPONSE_HEADERS = Set.of(
            "content-type",
            "content-length",
            "x-request-id",
            "retry-after",
            "date"
    );

    private static final int DRAIN_BUFFER_SIZE = 8_192;

    private final WebhookTransportOptions options;

    public WebhookResponseReader(WebhookTransportOptions options) {
        this.options = Objects.requireNonNull(options, "options must not be null");
    }

    public WebhookTransportResponse read(ClassicHttpResponse response, long startNanos) throws IOException {
        Objects.requireNonNull(response, "response must not be null");
        Map<String, String> safeHeaders = readAndValidateHeaders(response);

        int maxBodyBytes = options.maxResponseBodyBytes();
        long bytesRead = 0L;
        boolean overflow = false;

        HttpEntity entity = response.getEntity();
        if (entity != null) {
            InputStream in = entity.getContent();
            if (in != null) {
                try {
                    byte[] buffer = new byte[DRAIN_BUFFER_SIZE];
                    long maxAllowedRead = (long) maxBodyBytes + 1L;
                    while (bytesRead < maxAllowedRead) {
                        int toRead = (int) Math.min(buffer.length, maxAllowedRead - bytesRead);
                        int n = in.read(buffer, 0, toRead);
                        if (n == -1) {
                            break;
                        }
                        bytesRead += n;
                        if (bytesRead > maxBodyBytes) {
                            overflow = true;
                            break;
                        }
                    }
                } finally {
                    if (overflow && response instanceof ModalCloseable modalCloseable) {
                        // Do not call in.close() or allow HttpClient5 to run EntityUtils.consume() on overflow:
                        // ContentLengthInputStream.close()/ChunkedInputStream.close() drain the entire body to EOF.
                        modalCloseable.close(CloseMode.IMMEDIATE);
                        response.setEntity(null);
                    } else {
                        in.close();
                    }
                }
            }
        }

        long elapsedMillis = Math.max(0L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
        return new WebhookTransportResponse(response.getCode(), safeHeaders, bytesRead, elapsedMillis, overflow);
    }

    private Map<String, String> readAndValidateHeaders(ClassicHttpResponse response) {
        int maxHeaderBytes = options.maxResponseHeaderBytes();
        int totalWireBytes = 0;
        Map<String, String> filtered = new LinkedHashMap<>();

        for (Header header : response.getHeaders()) {
            String name = header.getName();
            String value = header.getValue();
            int nameLen = name == null ? 0 : name.length();
            int valueLen = value == null ? 0 : value.length();
            totalWireBytes += nameLen + valueLen + 4;
            if (totalWireBytes > maxHeaderBytes) {
                throw new WebhookTransportException(
                        WebhookTransportException.Kind.PROTOCOL_ERROR,
                        "Webhook response headers exceed maximum aggregate size of " + maxHeaderBytes + " bytes");
            }
            if (name != null) {
                String lower = name.toLowerCase(Locale.ROOT);
                if (SAFE_RESPONSE_HEADERS.contains(lower) && value != null) {
                    filtered.merge(lower, value, (existing, next) -> existing + ", " + next);
                }
            }
        }
        return filtered;
    }
}
