# IANA Special-Purpose Address Registry Snapshots

These CSV files are exact snapshots of the official IANA Special-Purpose Address Registries used by `com.runweave.common.security.IanaSpecialPurposeRegistry`.

## Provenance Metadata

- **IPv4 Source URL:** `https://www.iana.org/assignments/iana-ipv4-special-registry/iana-ipv4-special-registry-1.csv`
- **IPv6 Source URL:** `https://www.iana.org/assignments/iana-ipv6-special-registry/iana-ipv6-special-registry-1.csv`
- **Official IANA Last-Updated (IPv4 & IPv6):** `2025-10-09`
- **Retrieval Timestamp (UTC):** `2026-12-08T14:21:08Z`
- **IPv4 CSV SHA-256:** `cbc4b7653c8bc640ba1e8e5d4ebbf11e7c7a1d867e7f1593aad001d3f8632aac`
- **IPv6 CSV SHA-256:** `bf56772aef97fbf9b4a27c98b8511f2bb1ba96da4b9ccc12ab203a2496faba66`
- **Internal Policy Version:** `2025-10-09.1`

## Deliberate Conservative Policy Overrides

1. **`192.0.0.0/24` (IPv4):** Blocked in full even though IANA lists narrow globally-reachable exceptions (`192.0.0.9/32`, `192.0.0.10/32`).
2. **`2001::/23` (IPv6):** Blocked in full even though IANA lists narrow globally-reachable sub-allocations (`2001:1::1/128`, `2001:3::/32`, `2001:4:112::/48`, `2001:20::/28`, `2001:30::/28`).
3. **`::ffff:0:0/96` & `::ffff:0:0:0/96`:** IPv4-mapped and IPv4-translated IPv6 addresses are rejected outright.
4. **`64:ff9b:1::/48` vs `64:ff9b::/96` (NAT64):** Local-use NAT64 (`64:ff9b:1::/48`) is rejected outright; well-known NAT64 (`64:ff9b::/96`) extracts bytes `12..15` and enforces the full IPv4 deny policy.
5. **`2002::/16` (6to4):** IANA marks `Globally Reachable = N/A`; RunWeave extracts bytes `2..5` and enforces the full IPv4 deny policy.
6. **IPv6 Global Unicast (`2000::/3`):** All other IPv6 destinations must fall within `2000::/3` and not match any IANA or operator-configured deny CIDR. Deny rules always take precedence over more-specific entries.
