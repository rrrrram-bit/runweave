package com.runweave.worker.handler;

import com.runweave.common.domain.JobType;
import com.runweave.common.security.LogRedactor;
import com.runweave.common.security.SsrfBlockedException;
import com.runweave.common.security.ValidatedWebhookTarget;
import com.runweave.common.security.WebhookTargetValidator;
import com.runweave.worker.JobLogService;
import com.runweave.worker.handler.webhook.WebhookPayloadParser;
import com.runweave.worker.handler.webhook.WebhookRequestSpec;
import com.runweave.worker.handler.webhook.WebhookTransportClient;
import com.runweave.worker.handler.webhook.WebhookTransportException;
import com.runweave.worker.handler.webhook.WebhookTransportResponse;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Executes {@link JobType#HTTP_WEBHOOK} jobs with execution-time SSRF DNS re-validation,
 * pinned-IP HTTP transport, RunWeave tracing/idempotency headers, and cooperative cancellation.
 */
@Component
@Profile({"worker", "all"})
public class HttpWebhookJobHandler implements JobHandler {

    public static final String HEADER_IDEMPOTENCY_KEY = "X-RunWeave-Idempotency-Key";
    public static final String HEADER_JOB_ID = "X-RunWeave-Job-Id";
    public static final String HEADER_EXECUTION_ID = "X-RunWeave-Execution-Id";
    public static final String HEADER_LEASE_EPOCH = "X-RunWeave-Lease-Epoch";

    private static final Duration DEFAULT_DNS_TIMEOUT = Duration.ofSeconds(3);
    private static final Set<String> RESERVED_RUNWEAVE_HEADERS = Set.of(
            HEADER_IDEMPOTENCY_KEY.toLowerCase(Locale.ROOT),
            HEADER_JOB_ID.toLowerCase(Locale.ROOT),
            HEADER_EXECUTION_ID.toLowerCase(Locale.ROOT),
            HEADER_LEASE_EPOCH.toLowerCase(Locale.ROOT)
    );

    private final JobLogService jobLogService;
    private final WebhookTargetValidator targetValidator;
    private final WebhookPayloadParser payloadParser;
    private final WebhookTransportClient transportClient;

    public HttpWebhookJobHandler(
            JobLogService jobLogService,
            WebhookTargetValidator targetValidator,
            WebhookPayloadParser payloadParser,
            WebhookTransportClient transportClient
    ) {
        this.jobLogService = Objects.requireNonNull(jobLogService, "jobLogService must not be null");
        this.targetValidator = Objects.requireNonNull(targetValidator, "targetValidator must not be null");
        this.payloadParser = Objects.requireNonNull(payloadParser, "payloadParser must not be null");
        this.transportClient = Objects.requireNonNull(transportClient, "transportClient must not be null");
    }

    @Override
    public JobType getSupportedType() {
        return JobType.HTTP_WEBHOOK;
    }

    @Override
    public JobExecutionResult execute(JobExecutionContext context) throws InterruptedException {
        Objects.requireNonNull(context, "context must not be null");
        ExecutionControl control = context.executionControl();
        checkNotCancelledOrInterrupted(control);

        Object rawUrlObj = context.payload().get("url");
        if (!(rawUrlObj instanceof String rawUrl) || rawUrl.isBlank()) {
            throw new InvalidJobPayloadException("Payload field 'url' must be a non-blank string");
        }

        Duration dnsTimeout = resolveDnsTimeout(control);
        ValidatedWebhookTarget target;
        try {
            target = targetValidator.validateAndResolve(rawUrl, dnsTimeout, control);
        } catch (SsrfBlockedException ex) {
            return mapSsrfFailure(context, ex);
        }

        checkNotCancelledOrInterrupted(control);
        WebhookRequestSpec parsedSpec = payloadParser.parse(target, context.payload());
        WebhookRequestSpec effectiveSpec = attachRunWeaveHeaders(parsedSpec, context);

        jobLogService.infoBestEffort(
                context.executionId(),
                "Dispatching HTTP_WEBHOOK request to " + target.asciiHost(),
                Map.of(
                        "method", effectiveSpec.method(),
                        "host", target.asciiHost(),
                        "port", target.port(),
                        "attemptNumber", context.attemptNumber()
                )
        );

        WebhookTransportResponse response;
        try {
            response = transportClient.execute(effectiveSpec, control);
        } catch (WebhookTransportException ex) {
            return mapTransportException(context, target, ex);
        }

        int statusCode = response.statusCode();
        if (statusCode >= 200 && statusCode <= 299) {
            Map<String, Object> summary = new LinkedHashMap<>();
            summary.put("statusCode", statusCode);
            summary.put("method", effectiveSpec.method());
            summary.put("host", target.asciiHost());
            summary.put("bytesRead", response.bytesRead());
            summary.put("durationMillis", response.durationMillis());
            summary.put("bodyOverflow", response.bodyOverflow());
            if (!response.headers().isEmpty()) {
                summary.put("responseHeaders", response.headers());
            }
            jobLogService.infoBestEffort(
                    context.executionId(),
                    "HTTP_WEBHOOK request succeeded with status " + statusCode,
                    summary
            );
            return JobExecutionResult.success(summary);
        }

        boolean retryable = statusCode == 429 || (statusCode >= 500 && statusCode <= 599);
        String message = "Webhook returned HTTP " + statusCode + " from host " + target.asciiHost();
        jobLogService.warnBestEffort(
                context.executionId(),
                message,
                Map.of(
                        "statusCode", statusCode,
                        "retryable", retryable,
                        "host", target.asciiHost(),
                        "durationMillis", response.durationMillis()
                )
        );
        return JobExecutionResult.failure(message, retryable);
    }

    private JobExecutionResult mapSsrfFailure(JobExecutionContext context, SsrfBlockedException ex)
            throws InterruptedException {
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("Interrupted during webhook destination validation");
        }
        if (ex.isCancelled() || context.executionControl().isCancelled()) {
            return JobExecutionResult.failure("Webhook execution cancelled during destination validation", true);
        }
        boolean retryable = ex.isRetryableDnsFailure();
        String safeMessage = LogRedactor.redact(ex.getMessage());
        jobLogService.warnBestEffort(
                context.executionId(),
                "HTTP_WEBHOOK target validation blocked",
                Map.of("reason", ex.getReason().name(), "retryable", retryable)
        );
        return JobExecutionResult.failure(safeMessage, retryable);
    }

    private JobExecutionResult mapTransportException(
            JobExecutionContext context,
            ValidatedWebhookTarget target,
            WebhookTransportException ex
    ) throws InterruptedException {
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("Interrupted during webhook transport");
        }
        if (ex.getKind() == WebhookTransportException.Kind.CANCELLED) {
            return JobExecutionResult.failure("Webhook execution cancelled", true);
        }
        String safeMessage = LogRedactor.redact(ex.getMessage());
        jobLogService.warnBestEffort(
                context.executionId(),
                "HTTP_WEBHOOK transport failed: " + ex.getKind().name(),
                Map.of(
                        "kind", ex.getKind().name(),
                        "host", target.asciiHost(),
                        "retryable", true
                )
        );
        return JobExecutionResult.failure(safeMessage, true);
    }

    private static WebhookRequestSpec attachRunWeaveHeaders(
            WebhookRequestSpec spec,
            JobExecutionContext context
    ) {
        Map<String, String> merged = new LinkedHashMap<>(spec.headers().size() + 4);
        for (Map.Entry<String, String> entry : spec.headers().entrySet()) {
            if (!RESERVED_RUNWEAVE_HEADERS.contains(entry.getKey().toLowerCase(Locale.ROOT))) {
                merged.put(entry.getKey(), entry.getValue());
            }
        }
        merged.put(HEADER_IDEMPOTENCY_KEY, context.effectiveIdempotencyKey());
        merged.put(HEADER_JOB_ID, context.jobId().toString());
        merged.put(HEADER_EXECUTION_ID, context.executionId().toString());
        merged.put(HEADER_LEASE_EPOCH, Long.toString(context.leaseEpoch()));
        return new WebhookRequestSpec(
                spec.target(),
                spec.method(),
                merged,
                spec.body(),
                spec.contentType(),
                spec.timeoutMs()
        );
    }

    private static Duration resolveDnsTimeout(ExecutionControl control) {
        OptionalLong remaining = control.remainingNanos();
        if (remaining.isEmpty()) {
            return DEFAULT_DNS_TIMEOUT;
        }
        long remainingMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining.getAsLong()));
        return Duration.ofMillis(Math.min(DEFAULT_DNS_TIMEOUT.toMillis(), remainingMs));
    }

    private static void checkNotCancelledOrInterrupted(ExecutionControl control) throws InterruptedException {
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("Webhook execution interrupted");
        }
        control.isExpired();
        if (control.isCancelled()) {
            throw new InterruptedException("Webhook execution cancelled ("
                    + control.cancellationReason().map(Enum::name).orElse("CANCELLED") + ")");
        }
    }
}
