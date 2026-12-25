# RunWeave — OCI Always Free Public Demo Deployment Guide

This guide documents how to run RunWeave safely as a public portfolio demo on an **Oracle Cloud Infrastructure (OCI) Always Free ARM64 Ampere A1** instance using Docker Compose ([docker-compose.yml](file:///home/rrrrram/projects/runweave/docker-compose.yml) + [docker-compose.oci.yml](file:///home/rrrrram/projects/runweave/docker-compose.oci.yml)).

---

## 1. Architecture & Resource Footprint (`docker-compose.oci.yml`)

Layering [docker-compose.oci.yml](file:///home/rrrrram/projects/runweave/docker-compose.oci.yml) onto [docker-compose.yml](file:///home/rrrrram/projects/runweave/docker-compose.yml) bounds combined container memory limits to **~2,272 MiB** (typical steady-state RSS ~1.0–1.3 GiB) and caps PostgreSQL connections safely:

| Service | Container Limit | Key OCI Overrides |
|---|---:|---|
| `postgres` | `512m` | `shared_buffers=128MB`, `work_mem=4MB`, `max_connections=60` |
| `redis` | `192m` | `--appendonly yes --maxmemory 128mb --maxmemory-policy noeviction` |
| `api` | `512m` | `-Xms128m -Xmx320m`, Hikari `10` max / `2` min |
| `scheduler` | `384m` | `-Xms96m -Xmx224m`, Hikari `5` max / `1` min, `RUNWEAVE_SCHEDULING_POOL_SIZE=6` |
| `worker` | `576m` | `-Xms128m -Xmx384m`, Hikari `12` max / `2` min, `RUNWEAVE_WORKER_MAX_CONCURRENCY=15` |
| `web` | `96m` | Non-root Nginx static SPA + `/api` reverse proxy |

Total maximum Hikari pool size across `api + scheduler + 1 worker` is `10 + 5 + 12 = 27 <= 60` (`postgres max_connections`), leaving headroom for administrative `psql` checks.

---

## 2. Restricted Public Demo Controls (`Role.DEMO`)

When `RUNWEAVE_DEMO_ENABLED=true`, `DemoAccountInitializer` idempotently provisions a single restricted `DEMO` account (`RUNWEAVE_DEMO_EMAIL`, `RUNWEAVE_DEMO_PASSWORD`) on `api` startup (refusing passwords shorter than 12 characters and never repurposing an `ADMIN` account):

- **Prohibited Endpoints & Operations (`403 Forbidden`)**:
  - Blocked from all `ADMIN` routes (`/api/v1/workers/**`, `/api/v1/dlq/**`, `/api/v1/admin/**`, and non-health `/actuator/**`).
  - Blocked from creating **`HTTP_WEBHOOK` jobs and schedules** in `DemoPolicyEnforcer` (prevents outbound SSRF/webhook abuse from a shared public login).
  - Enforced cross-tenant ownership isolation on jobs, executions, logs, schedules, and artifacts (`USER`/`DEMO` cannot read or cancel another user's resources).
- **Tighter Demo Rate Limits (Redis)**:
  - `POST /api/v1/jobs`: `15 requests / 60s` (`RUNWEAVE_DEMO_JOB_CREATE_MAX_REQUESTS`, vs `60/60s` standard)
  - `POST /api/v1/schedules`: `5 requests / 60s` (`RUNWEAVE_DEMO_SCHEDULE_CREATE_MAX_REQUESTS`, vs `30/60s` standard)
- **Job Size, Delay & Schedule Caps**:
  - `timeoutMs <= 60,000` (`60s`), `maxRetries <= 2` (and applied as `DEMO` defaults when omitted)
  - `DELAYED` `scheduledAt <= now + 3600s` (`1h`)
  - `DATA_SYNC`: `recordCount <= 1,000`, `simulateStepDelayMs <= 500`
  - `REPORT_GENERATION`: `sections <= 10`, `table rows <= 100`, `total text <= 25,000` chars, `simulateStepDelayMs <= 500`, max payload `32 KiB`
  - Schedules: max `3` active schedules, minimum cron interval `>= 60s`
- **Automatic Demo Data Cleanup**:
  - `ArtifactService` (`worker`) purges expired `DEMO`-owned `READY` artifacts after `PT1H` (`RUNWEAVE_DEMO_ARTIFACT_RETENTION`) using crash-safe `READY -> DELETING -> disk delete -> DB delete`.
  - `RetentionCleanupService` (`scheduler`) purges terminal `DEMO` jobs, executions, cascading `job_logs`, `dead_letter_jobs`, and expired `DEMO` schedules after `PT1H` (`RUNWEAVE_DEMO_DATA_RETENTION`) without deleting active jobs or standard `USER`/`ADMIN` data.

---

## 3. Environment Preparation (`.env`)

Copy `.env.example` to `.env` on the OCI VM and populate strong random secrets:

```bash
cp .env.example .env
chmod 600 .env
```

Recommended public-demo values in `.env` (replace all placeholder passwords/secrets):

```dotenv
RUNWEAVE_JWT_SECRET=<32-plus-byte-random-secret>
POSTGRES_PASSWORD=<strong-postgres-password>
REDIS_PASSWORD=<strong-redis-password>

# Keep web bound to loopback when fronted by Caddy/Nginx HTTPS on the VM
RUNWEAVE_WEB_BIND=127.0.0.1
RUNWEAVE_WEB_PORT=3000
RUNWEAVE_TRUST_FORWARDED_HEADERS=true
RUNWEAVE_TRUST_UPSTREAM_PROXY=true
RUNWEAVE_CORS_ALLOWED_ORIGIN_PATTERNS=https://demo.example.com

# Restricted Public Demo account
RUNWEAVE_DEMO_ENABLED=true
RUNWEAVE_DEMO_EMAIL=demo@example.com
RUNWEAVE_DEMO_PASSWORD=<12-plus-char-demo-password>
RUNWEAVE_DEMO_DATA_RETENTION=PT1H
RUNWEAVE_DEMO_ARTIFACT_RETENTION=PT1H
```

Optionally pass `VITE_DEMO_EMAIL=demo@example.com` as a frontend build arg only if you want the **Fill Demo Email** helper shown on `/login`.

---

## 4. Network, TLS & Firewall Hardening

1. **Ingress Firewall (OCI VCN Security List + Host `iptables`/`ufw`)**:
   - Allow inbound TCP `80` (ACME HTTP-01 / HTTPS redirect) and `443` (HTTPS) only.
   - Keep `3000`, `5432`, `6379`, and `8080` unexposed to the public internet (`postgres`, `redis`, and `api` expose zero host ports in `docker-compose.yml` + `docker-compose.oci.yml`).
2. **External TLS Reverse Proxy (e.g., Caddy on Host) & Two-Hop IP Preservation**:
   - Terminate TLS externally and proxy `https://demo.example.com` → `http://127.0.0.1:3000` forwarding `X-Forwarded-For`, `X-Forwarded-Proto`, and `Host`.
   - Layering `docker-compose.oci.yml` sets `RUNWEAVE_TRUST_UPSTREAM_PROXY=true` on `web`, enabling Nginx `ngx_http_realip_module` (`set_real_ip_from` over loopback/Docker bridge CIDRs) so `web` extracts the rightmost external client IP appended by Caddy into `$remote_addr`, appends it via `$proxy_add_x_forwarded_for`, preserves `X-Forwarded-Proto`, and forwards both to `api`.
   - `api` (`RUNWEAVE_TRUST_FORWARDED_HEADERS=true`) verifies that the direct TCP peer matches `RUNWEAVE_TRUSTED_PROXY_CIDRS` before resolving the rightmost `X-Forwarded-For` client IP, ensuring direct untrusted peers cannot spoof rate limits while each external user receives an isolated auth rate-limit bucket.

---

## 5. Remaining Public Demo Trade-offs

Before opening a public OCI demo to untrusted traffic, note two intentional design trade-offs in the current authentication/registration model:

1. **Open Public Self-Registration (`POST /api/v1/auth/register`)**:
   - Self-registration remains `permitAll()` and issues `Role.USER` accounts with standard per-user limits (`60` jobs / `60s`, `30` schedules / `60s`, `HTTP_WEBHOOK` permitted subject to SSRF validation), constrained only by the `5 / 60s` per-IP registration rate limit.
   - If you do not want anonymous visitors registering unrestricted `USER` accounts on a portfolio VM, either restrict `/api/v1/auth/register` at the Caddy reverse proxy or disable public registration deliberately as a follow-up policy change.
2. **Shared Single `DEMO` Account Quota & Tenant Isolation**:
   - When multiple visitors log into the single provisioned `DEMO` account (`RUNWEAVE_DEMO_EMAIL`), they share the same `user.id()` on the backend.
   - Consequently, concurrent visitors share one per-user rate-limit budget (`15` jobs / `60s`, `5` schedules / `60s`, max `3` active schedules) and can view, cancel, delete, or download jobs, artifacts, and schedules created by other visitors using that shared login until the `PT1H` retention cleanup removes them.

---

## 6. Pre-Deployment Verification Commands (Local Validation Only)

Validate rendered OCI Compose syntax cleanly without starting or deploying containers:

```bash
POSTGRES_PASSWORD=validate_pg REDIS_PASSWORD=validate_redis RUNWEAVE_JWT_SECRET=0123456789abcdef0123456789abcdef \
  docker compose -f docker-compose.yml -f docker-compose.oci.yml config -q
```

To build and launch on the target OCI VM once `.env` and TLS proxy are configured:

```bash
docker compose -f docker-compose.yml -f docker-compose.oci.yml up --build -d
curl -fsS http://127.0.0.1:3000/actuator/health
```
