#!/bin/sh
set -eu

CONF_FILE="/etc/nginx/conf.d/00-realip.conf"
TRUST_PROXY="${RUNWEAVE_TRUST_UPSTREAM_PROXY:-false}"
CIDRS="${RUNWEAVE_UPSTREAM_PROXY_CIDRS:-127.0.0.1/32 10.0.0.0/8 172.16.0.0/12 192.168.0.0/16 ::1/128 fc00::/7}"

if [ "$TRUST_PROXY" != "true" ]; then
    cat <<'EOF' > "$CONF_FILE"
geo $realip_remote_addr $trust_upstream_proxy {
    default 0;
}
EOF
    exit 0
fi

NORMALIZED_CIDRS=$(printf '%s' "$CIDRS" | tr ',' ' ')
if [ -z "$(printf '%s' "$NORMALIZED_CIDRS" | tr -d '[:space:]')" ]; then
    echo "RUNWEAVE_UPSTREAM_PROXY_CIDRS must not be empty when RUNWEAVE_TRUST_UPSTREAM_PROXY=true" >&2
    exit 1
fi

{
    for cidr in $NORMALIZED_CIDRS; do
        case "$cidr" in
            *[!0-9a-fA-F:./]*)
                echo "Invalid RUNWEAVE_UPSTREAM_PROXY_CIDRS entry: $cidr" >&2
                exit 1
                ;;
        esac
        printf 'set_real_ip_from %s;\n' "$cidr"
    done
    printf 'real_ip_header X-Forwarded-For;\n'
    printf 'real_ip_recursive on;\n'
    printf 'geo $realip_remote_addr $trust_upstream_proxy {\n'
    printf '    default 0;\n'
    for cidr in $NORMALIZED_CIDRS; do
        printf '    %s 1;\n' "$cidr"
    done
    printf '}\n'
} > "$CONF_FILE"
