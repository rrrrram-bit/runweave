package com.runweave.common.security;

import com.runweave.common.exception.BadRequestException;
import com.runweave.worker.handler.CancellationReason;
import com.runweave.worker.handler.ExecutionControl;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WebhookTargetValidatorTest {

    private final IanaSpecialPurposeRegistry registry = new IanaSpecialPurposeRegistry();

    @Test
    void rejectsMalformedUrlsSchemesUserinfoPortsZoneIdsAndNonStandardNumericIps() {
        WebhookTargetValidator validator = new WebhookTargetValidator(
                registry, (host, timeout) -> List.of(InetAddress.getByName("93.184.216.34")));

        List<String> invalidUrls = List.of(
                "",
                "   ",
                "not-a-url",
                "ftp://example.com/file",
                "file:///etc/passwd",
                "https://user:pass@example.com/hook",
                "https://allowed.com@127.0.0.1/hook",
                "http://example.com:443/hook",
                "https://example.com:80/hook",
                "https://example.com:8080/hook",
                "https://example.com/hook#frag",
                "http://[::1%eth0]/hook",
                "http://[2606:2800:220::1%25eth0]/hook",
                "http://[::ffff:93.184.216.34]/hook",
                "http://2130706433/hook",
                "http://0x7f000001/hook",
                "http://0177.0.0.1/hook",
                "http://127.1/hook",
                "https://example.com/hook\r\n"
        );

        for (String url : invalidUrls) {
            assertThatThrownBy(() -> validator.validateAndResolve(url))
                    .as("Expected SsrfBlockedException for %s", url)
                    .isInstanceOf(SsrfBlockedException.class);
        }
    }

    @Test
    void canonicalizesUnicodeIdnsAndValidatesPunycodeEquivalence() throws Exception {
        InetAddress publicIp = InetAddress.getByName("93.184.216.34");
        WebhookTargetValidator validator = new WebhookTargetValidator(registry, (host, timeout) -> {
            assertThat(host).isEqualTo("xn--mnchen-3ya.example");
            return List.of(publicIp);
        });

        ValidatedWebhookTarget fromUnicode = validator.validateAndResolve("https://m\u00fcnchen.example/webhook?a=1");
        ValidatedWebhookTarget fromPunycode = validator.validateAndResolve("https://xn--mnchen-3ya.example/webhook?a=1");

        assertThat(fromUnicode.asciiHost()).isEqualTo("xn--mnchen-3ya.example");
        assertThat(fromUnicode.canonicalUri()).isEqualTo(fromPunycode.canonicalUri());
        assertThat(fromUnicode.pinnedAddresses()).containsExactly(publicIp);
    }

    @Test
    void rejectsMixedPublicAndPrivateDnsAnswersAndPropagatesBadRequestViaSsrfValidator() throws Exception {
        InetAddress publicIp = InetAddress.getByName("93.184.216.34");
        InetAddress privateIp = InetAddress.getByName("10.0.0.5");

        WebhookTargetValidator mixedValidator = new WebhookTargetValidator(
                registry, (host, timeout) -> List.of(publicIp, privateIp));
        assertThatThrownBy(() -> mixedValidator.validateAndResolve("https://dual.example/hook"))
                .isInstanceOf(SsrfBlockedException.class);

        SsrfValidator ssrfValidator = new SsrfValidator(mixedValidator, registry);
        assertThatThrownBy(() -> ssrfValidator.validateAndResolve("https://dual.example/hook"))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("restricted");

        WebhookTargetValidator failingDns = new WebhookTargetValidator(registry, (host, timeout) -> {
            throw new UnknownHostException("NXDOMAIN");
        });
        assertThatThrownBy(() -> failingDns.validateAndResolve("https://missing.example/hook"))
                .isInstanceOf(SsrfBlockedException.class);
    }

    @Test
    void cancellationAwareValidateAndResolvePropagatesCancellationAndInterruption() throws Exception {
        InetAddress publicIp = InetAddress.getByName("93.184.216.34");
        WebhookTargetValidator validator = new WebhookTargetValidator(
                registry, (host, timeout) -> List.of(publicIp));

        ExecutionControl cancelled = ExecutionControl.unbounded();
        cancelled.cancel(CancellationReason.LEASE_LOST);
        assertThatThrownBy(() -> validator.validateAndResolve(
                "https://hooks.example.com/events", Duration.ofSeconds(1), cancelled))
                .isInstanceOf(SsrfBlockedException.class)
                .satisfies(ex -> {
                    SsrfBlockedException sbe = (SsrfBlockedException) ex;
                    assertThat(sbe.isCancelled()).isTrue();
                    assertThat(sbe.getCancellationReason()).isEqualTo(CancellationReason.LEASE_LOST);
                });

        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> validator.validateAndResolve(
                    "https://hooks.example.com/events", Duration.ofSeconds(1), ExecutionControl.unbounded()))
                    .isInstanceOf(InterruptedException.class);
        } finally {
            Thread.interrupted();
        }
    }
}
