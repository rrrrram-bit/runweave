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

    @Test
    void preservesPercentEncodedPathsAvoidsDoubleEncodingAndHandlesBracketedQueriesAndIpv6Hosts()
            throws Exception {
        InetAddress publicIp = InetAddress.getByName("93.184.216.34");
        WebhookTargetValidator validator = new WebhookTargetValidator(
                registry, (host, timeout) -> List.of(publicIp));

        // Preserves %2F, %20, %25 without double-encoding into %252F / %2520 / %2525
        ValidatedWebhookTarget slashAndSpace = validator.validateAndResolve(
                "https://hooks.example.com/api/v1/items%2F123/hook%20name%25raw?token=a%2Fb&space=x%20y");
        assertThat(slashAndSpace.canonicalUri().toASCIIString())
                .isEqualTo("https://hooks.example.com:443/api/v1/items%2F123/hook%20name%25raw?token=a%2Fb&space=x%20y");
        assertThat(slashAndSpace.canonicalUri().getRawPath())
                .isEqualTo("/api/v1/items%2F123/hook%20name%25raw");
        assertThat(slashAndSpace.canonicalUri().getRawQuery())
                .isEqualTo("token=a%2Fb&space=x%20y");

        // Bracketed query parameters are preserved safely in canonical URI
        ValidatedWebhookTarget bracketQuery = validator.validateAndResolve(
                "https://hooks.example.com/events?filter[status]=active&ids[]=1&ids[]=2");
        assertThat(bracketQuery.canonicalUri().getRawQuery())
                .isEqualTo("filter%5Bstatus%5D=active&ids%5B%5D=1&ids%5B%5D=2");

        // Empty path with query normalizes to "/"
        ValidatedWebhookTarget rootWithQuery = validator.validateAndResolve(
                "http://hooks.example.com?filter[type]=sync%20ok");
        assertThat(rootWithQuery.canonicalUri().toASCIIString())
                .isEqualTo("http://hooks.example.com:80/?filter%5Btype%5D=sync%20ok");

        // Public IPv6 host literal with encoded path & bracketed query
        ValidatedWebhookTarget ipv6Target = validator.validateAndResolve(
                "https://[2606:2800:220::1]/v1/a%2Fb?k[0]=v%201");
        assertThat(ipv6Target.asciiHost()).isEqualTo("2606:2800:220::1");
        assertThat(ipv6Target.canonicalUri().toASCIIString())
                .isEqualTo("https://[2606:2800:220::1]:443/v1/a%2Fb?k%5B0%5D=v%201");
    }

    @Test
    void rejectsMalformedPercentEscapesBackslashesInvalidQueryAndHostileIpv6Destinations() {
        WebhookTargetValidator validator = new WebhookTargetValidator(
                registry, (host, timeout) -> List.of(InetAddress.getByName("93.184.216.34")));

        List<String> invalidUrls = List.of(
                "https://hooks.example.com/bad%ZZpath",
                "https://hooks.example.com/trailing%",
                "https://hooks.example.com/short%2",
                "https://hooks.example.com/ok?q=%2G",
                "https://hooks.example.com/ok?q=abc%",
                "https://hooks.example.com/a\\b",
                "https://hooks.example.com/ok?q=a\\b",
                "https://hooks.example.com/path[unencoded]",
                "https://hooks.example.com/ok?q=<script>",
                "http://[::1]/a%2Fb",
                "http://[fd00::1]/a%2Fb",
                "https://169.254.169.254/latest/meta-data"
        );

        for (String url : invalidUrls) {
            assertThatThrownBy(() -> validator.validateAndResolve(url))
                    .as("Expected SsrfBlockedException for %s", url)
                    .isInstanceOf(SsrfBlockedException.class);
        }
    }
}
