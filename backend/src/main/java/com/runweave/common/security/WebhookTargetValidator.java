package com.runweave.common.security;

import com.runweave.worker.handler.ExecutionControl;
import org.springframework.stereotype.Component;

import java.net.IDN;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Validates webhook URLs, canonicalizes IDNs using {@link IDN#USE_STD3_ASCII_RULES},
 * enforces scheme/port and authority rules, resolves DNS via {@link DnsResolverGateway},
 * and validates every returned IP address against {@link IanaSpecialPurposeRegistry}.
 */
@Component
public class WebhookTargetValidator {

    private static final Duration DEFAULT_DNS_TIMEOUT = Duration.ofSeconds(3);

    private static final Pattern STRICT_IPV4_PATTERN = Pattern.compile(
            "^(?:0|[1-9]\\d{0,2})\\.(?:0|[1-9]\\d{0,2})\\.(?:0|[1-9]\\d{0,2})\\.(?:0|[1-9]\\d{0,2})$"
    );
    private static final Pattern NUMERIC_OR_HEX_HOST_PATTERN = Pattern.compile(
            "^(?:0[xX][0-9a-fA-F]+|\\d+(?:\\.\\d+)*|[0-9a-fA-F]+(?:\\.[0-9a-fA-F]+){1,3})$"
    );

    private final IanaSpecialPurposeRegistry registry;
    private final DnsResolverGateway dnsResolverGateway;

    public WebhookTargetValidator(
            IanaSpecialPurposeRegistry registry,
            DnsResolverGateway dnsResolverGateway
    ) {
        this.registry = Objects.requireNonNull(registry, "registry must not be null");
        this.dnsResolverGateway = Objects.requireNonNull(dnsResolverGateway, "dnsResolverGateway must not be null");
    }

    public ValidatedWebhookTarget validateAndResolve(String rawUrl) {
        return validateAndResolve(rawUrl, DEFAULT_DNS_TIMEOUT);
    }

    public ValidatedWebhookTarget validateAndResolve(String rawUrl, Duration dnsTimeout) {
        try {
            return validateAndResolveInternal(rawUrl, dnsTimeout, null);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new SsrfBlockedException("Webhook DNS resolution interrupted", ex);
        }
    }

    public ValidatedWebhookTarget validateAndResolve(
            String rawUrl,
            Duration dnsTimeout,
            ExecutionControl executionControl) throws SsrfBlockedException, InterruptedException {
        Objects.requireNonNull(executionControl, "executionControl must not be null");
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("Webhook destination validation interrupted");
        }
        return validateAndResolveInternal(rawUrl, dnsTimeout, executionControl);
    }

    private ValidatedWebhookTarget validateAndResolveInternal(
            String rawUrl,
            Duration dnsTimeout,
            ExecutionControl executionControl) throws InterruptedException {
        if (executionControl != null) {
            executionControl.isExpired();
            if (executionControl.isCancelled()) {
                throw new SsrfBlockedException(
                        "Webhook destination validation cancelled",
                        DnsResolutionException.cancelled("unknown", executionControl.cancellationReason().orElse(null)));
            }
        }
        if (rawUrl == null || rawUrl.isBlank()) {
            throw new SsrfBlockedException("Webhook URL must not be empty");
        }
        for (int i = 0; i < rawUrl.length(); i++) {
            char c = rawUrl.charAt(i);
            if (Character.isISOControl(c) || Character.isWhitespace(c)) {
                throw new SsrfBlockedException("Webhook URL contains invalid whitespace or control characters");
            }
        }
        String trimmed = rawUrl;
        if (trimmed.indexOf('#') >= 0) {
            throw new SsrfBlockedException("Webhook URL must not contain a fragment");
        }

        int schemeSep = trimmed.indexOf("://");
        if (schemeSep <= 0) {
            throw new SsrfBlockedException("Malformed webhook URL");
        }
        String scheme = trimmed.substring(0, schemeSep).toLowerCase(Locale.ROOT);
        if (!"http".equals(scheme) && !"https".equals(scheme)) {
            throw new SsrfBlockedException("Only http and https schemes are allowed");
        }

        int afterScheme = schemeSep + 3;
        int pathStart = findFirstDelimiter(trimmed, afterScheme);
        String rawAuthority = pathStart >= 0
                ? trimmed.substring(afterScheme, pathStart)
                : trimmed.substring(afterScheme);
        String rest = pathStart >= 0 ? trimmed.substring(pathStart) : "";

        if (rawAuthority.isEmpty()) {
            throw new SsrfBlockedException("Webhook URL must contain a valid authority");
        }
        if (rawAuthority.indexOf('@') >= 0) {
            throw new SsrfBlockedException("Webhook URL must not contain userinfo");
        }

        ParsedAuthority parsedAuthority = parseAuthority(rawAuthority, scheme);
        String asciiHost = parsedAuthority.asciiHost();
        int port = parsedAuthority.port();

        URI canonicalUri = buildCanonicalUri(scheme, asciiHost, parsedAuthority.ipv6Literal(), port, rest);

        List<InetAddress> addresses;
        if (parsedAuthority.ipLiteral() != null) {
            addresses = List.of(parsedAuthority.ipLiteral());
        } else {
            try {
                addresses = executionControl != null
                        ? dnsResolverGateway.resolveAll(asciiHost, dnsTimeout, executionControl)
                        : dnsResolverGateway.resolveAll(asciiHost, dnsTimeout);
            } catch (DnsResolutionException ex) {
                throw new SsrfBlockedException("Unable to resolve webhook host: " + asciiHost, ex);
            } catch (UnknownHostException ex) {
                throw new SsrfBlockedException("Unable to resolve webhook host: " + asciiHost, ex);
            }
        }

        if (executionControl != null) {
            executionControl.isExpired();
            if (executionControl.isCancelled()) {
                throw new SsrfBlockedException(
                        "Webhook destination validation cancelled",
                        DnsResolutionException.cancelled(asciiHost, executionControl.cancellationReason().orElse(null)));
            }
        }

        if (addresses == null || addresses.isEmpty()) {
            throw new SsrfBlockedException("No IP addresses resolved for host: " + asciiHost);
        }

        for (InetAddress address : addresses) {
            if (registry.isRestricted(address)) {
                throw new SsrfBlockedException("Target webhook URL resolves to a restricted IP address");
            }
        }

        return new ValidatedWebhookTarget(canonicalUri, asciiHost, port, addresses);
    }

    private ParsedAuthority parseAuthority(String rawAuthority, String scheme) {
        int defaultPort = "https".equals(scheme) ? 443 : 80;
        if (rawAuthority.startsWith("[")) {
            int closeBracket = rawAuthority.indexOf(']');
            if (closeBracket <= 1) {
                throw new SsrfBlockedException("Malformed IPv6 authority in webhook URL");
            }
            String literal = rawAuthority.substring(1, closeBracket);
            if (literal.indexOf('%') >= 0) {
                throw new SsrfBlockedException("IPv6 zone identifiers are not allowed");
            }
            String portSuffix = rawAuthority.substring(closeBracket + 1);
            int port = parseOptionalPort(portSuffix, defaultPort, scheme);
            InetAddress ipv6 = parseStrictIpv6Literal(literal);
            return new ParsedAuthority(literal.toLowerCase(Locale.ROOT), port, true, ipv6);
        }

        if (rawAuthority.indexOf('[') >= 0 || rawAuthority.indexOf(']') >= 0) {
            throw new SsrfBlockedException("Malformed brackets in webhook authority");
        }

        int colonIdx = rawAuthority.indexOf(':');
        String rawHost;
        int port;
        if (colonIdx >= 0) {
            if (rawAuthority.indexOf(':', colonIdx + 1) >= 0) {
                throw new SsrfBlockedException("Malformed host:port in webhook authority");
            }
            rawHost = rawAuthority.substring(0, colonIdx);
            port = parseOptionalPort(rawAuthority.substring(colonIdx), defaultPort, scheme);
        } else {
            rawHost = rawAuthority;
            port = defaultPort;
        }

        if (rawHost.isBlank()) {
            throw new SsrfBlockedException("Webhook URL must contain a valid host");
        }
        if (rawHost.indexOf('%') >= 0) {
            throw new SsrfBlockedException("Percent-encoded hostnames or zone identifiers are not allowed");
        }

        // Reject non-standard numeric IPv4 (decimal, hex, octal, shorthand) before IDN/DNS
        if (NUMERIC_OR_HEX_HOST_PATTERN.matcher(rawHost).matches()) {
            if (!STRICT_IPV4_PATTERN.matcher(rawHost).matches()) {
                throw new SsrfBlockedException("Non-standard numeric IPv4 addresses are not allowed");
            }
            InetAddress ipv4 = parseStrictIpv4Literal(rawHost);
            return new ParsedAuthority(rawHost, port, false, ipv4);
        }

        String asciiHost;
        try {
            asciiHost = IDN.toASCII(rawHost, IDN.USE_STD3_ASCII_RULES).toLowerCase(Locale.ROOT);
        } catch (IllegalArgumentException ex) {
            throw new SsrfBlockedException("Invalid internationalized domain name", ex);
        }

        if (asciiHost.isBlank() || ".".equals(asciiHost) || asciiHost.endsWith(".")) {
            throw new SsrfBlockedException("Webhook URL must contain a valid host");
        }

        // Re-check canonicalized host in case IDN conversion produced a non-standard numeric host
        if (NUMERIC_OR_HEX_HOST_PATTERN.matcher(asciiHost).matches()) {
            if (!STRICT_IPV4_PATTERN.matcher(asciiHost).matches()) {
                throw new SsrfBlockedException("Non-standard numeric IPv4 addresses are not allowed");
            }
            InetAddress ipv4 = parseStrictIpv4Literal(asciiHost);
            return new ParsedAuthority(asciiHost, port, false, ipv4);
        }

        return new ParsedAuthority(asciiHost, port, false, null);
    }

    private static int parseOptionalPort(String suffix, int defaultPort, String scheme) {
        if (suffix.isEmpty()) {
            return defaultPort;
        }
        if (!suffix.startsWith(":") || suffix.length() == 1) {
            throw new SsrfBlockedException("Malformed port in webhook URL");
        }
        String digits = suffix.substring(1);
        for (int i = 0; i < digits.length(); i++) {
            if (!Character.isDigit(digits.charAt(i))) {
                throw new SsrfBlockedException("Malformed port in webhook URL");
            }
        }
        int port;
        try {
            port = Integer.parseInt(digits);
        } catch (NumberFormatException ex) {
            throw new SsrfBlockedException("Port out of range in webhook URL", ex);
        }
        int allowedPort = "https".equals(scheme) ? 443 : 80;
        if (port != allowedPort) {
            throw new SsrfBlockedException("Port " + port + " is not allowed for scheme " + scheme);
        }
        return port;
    }

    private static InetAddress parseStrictIpv4Literal(String dottedQuad) {
        String[] parts = dottedQuad.split("\\.");
        if (parts.length != 4) {
            throw new SsrfBlockedException("Invalid IPv4 literal");
        }
        byte[] bytes = new byte[4];
        for (int i = 0; i < 4; i++) {
            int val = Integer.parseInt(parts[i]);
            if (val < 0 || val > 255) {
                throw new SsrfBlockedException("Invalid IPv4 octet");
            }
            bytes[i] = (byte) val;
        }
        try {
            return InetAddress.getByAddress(dottedQuad, bytes);
        } catch (UnknownHostException ex) {
            throw new SsrfBlockedException("Invalid IPv4 literal", ex);
        }
    }

    private static InetAddress parseStrictIpv6Literal(String literal) {
        if (!literal.contains(":")) {
            throw new SsrfBlockedException("Invalid IPv6 literal");
        }
        try {
            InetAddress addr = InetAddress.getByName("[" + literal + "]");
            // Java's InetAddress converts ::ffff:0:0/96 to Inet4Address; reject IPv4-mapped IPv6 literals outright
            if (addr instanceof java.net.Inet4Address) {
                throw new SsrfBlockedException("IPv4-mapped IPv6 addresses are not allowed");
            }
            return addr;
        } catch (UnknownHostException ex) {
            throw new SsrfBlockedException("Invalid IPv6 literal", ex);
        }
    }

    private static URI buildCanonicalUri(String scheme, String asciiHost, boolean ipv6Literal, int port, String rest) {
        String path = "";
        String rawQuery = null;
        if (!rest.isEmpty()) {
            int qIdx = rest.indexOf('?');
            if (qIdx >= 0) {
                path = rest.substring(0, qIdx);
                rawQuery = rest.substring(qIdx + 1);
            } else {
                path = rest;
            }
        }
        if (path.isEmpty()) {
            path = "/";
        } else if (!path.startsWith("/")) {
            throw new SsrfBlockedException("Malformed path in webhook URL");
        }
        if (path.indexOf('\\') >= 0) {
            throw new SsrfBlockedException("Malformed path in webhook URL");
        }
        validatePercentEscapes(path);

        String canonicalQuery = null;
        if (rawQuery != null) {
            if (rawQuery.indexOf('\\') >= 0) {
                throw new SsrfBlockedException("Malformed query in webhook URL");
            }
            validatePercentEscapes(rawQuery);
            canonicalQuery = encodeQueryBrackets(rawQuery);
        }

        String authorityHost = ipv6Literal ? "[" + asciiHost + "]" : asciiHost;
        StringBuilder assembled = new StringBuilder();
        assembled.append(scheme).append("://").append(authorityHost).append(':').append(port).append(path);
        if (canonicalQuery != null) {
            assembled.append('?').append(canonicalQuery);
        }

        try {
            URI uri = new URI(assembled.toString()).parseServerAuthority();
            if (uri.getRawUserInfo() != null || uri.getRawFragment() != null) {
                throw new SsrfBlockedException("Malformed webhook URL");
            }
            if (!scheme.equals(uri.getScheme()) || uri.getHost() == null || uri.getPort() != port) {
                throw new SsrfBlockedException("Malformed webhook URL");
            }
            return uri;
        } catch (URISyntaxException | IllegalArgumentException ex) {
            throw new SsrfBlockedException("Malformed webhook URL", ex);
        }
    }

    private static void validatePercentEscapes(String segment) {
        for (int i = 0; i < segment.length(); i++) {
            if (segment.charAt(i) == '%') {
                if (i + 2 >= segment.length()
                        || !isHexDigit(segment.charAt(i + 1))
                        || !isHexDigit(segment.charAt(i + 2))) {
                    throw new SsrfBlockedException("Malformed percent-encoding in webhook URL");
                }
                i += 2;
            }
        }
    }

    private static boolean isHexDigit(char c) {
        return (c >= '0' && c <= '9')
                || (c >= 'a' && c <= 'f')
                || (c >= 'A' && c <= 'F');
    }

    private static String encodeQueryBrackets(String rawQuery) {
        if (rawQuery.indexOf('[') < 0 && rawQuery.indexOf(']') < 0) {
            return rawQuery;
        }
        StringBuilder sb = new StringBuilder(rawQuery.length() + 8);
        for (int i = 0; i < rawQuery.length(); i++) {
            char c = rawQuery.charAt(i);
            if (c == '[') {
                sb.append("%5B");
            } else if (c == ']') {
                sb.append("%5D");
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    private static int findFirstDelimiter(String value, int startIndex) {
        int slash = value.indexOf('/', startIndex);
        int query = value.indexOf('?', startIndex);
        if (slash < 0) {
            return query;
        }
        if (query < 0) {
            return slash;
        }
        return Math.min(slash, query);
    }

    private record ParsedAuthority(String asciiHost, int port, boolean ipv6Literal, InetAddress ipLiteral) {}
}
