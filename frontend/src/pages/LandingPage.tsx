import { Link } from 'react-router-dom';
import {
  Activity,
  ArrowRight,
  CalendarClock,
  CheckCircle2,
  Cpu,
  Database,
  RefreshCw,
  Server,
  ShieldCheck,
  Terminal,
  Zap,
} from 'lucide-react';
import { PublicFooter, PublicNavbar } from '../components/public/PublicLayout';

const ARCHITECTURE_STAGES = [
  {
    step: '01',
    name: 'API',
    subtitle: 'Idempotent Ingress',
    description:
      'Validates payloads, enforces Idempotency-Key deduplication, and persists job state atomically.',
    icon: Terminal,
  },
  {
    step: '02',
    name: 'Scheduler',
    subtitle: 'Cron & Outbox',
    description:
      'Evaluates 6-field Spring cron schedules, applies misfire policies, and emits outbox events.',
    icon: CalendarClock,
  },
  {
    step: '03',
    name: 'Queue',
    subtitle: 'Priority Dispatch',
    description:
      'Routes CRITICAL, HIGH, NORMAL, and LOW workloads through Redis priority queues.',
    icon: Zap,
  },
  {
    step: '04',
    name: 'Workers',
    subtitle: 'Virtual-Thread Pool',
    description:
      'Claims work with monotonic PostgreSQL lease_epoch fencing and sends periodic heartbeats.',
    icon: Cpu,
  },
  {
    step: '05',
    name: 'Results',
    subtitle: 'Traces & Replay',
    description:
      'Captures execution attempts, structured logs, exponential retries, and Dead Letter Queue state.',
    icon: CheckCircle2,
  },
] as const;

const FEATURES = [
  {
    title: 'Job Scheduling',
    description:
      'Run immediate, delayed, or recurring 6-field Spring cron jobs with IANA timezone support and SKIP, FIRE_ONCE, or CATCH_UP misfire policies.',
    icon: CalendarClock,
  },
  {
    title: 'Retries & Backoff',
    description:
      'Configure per-job maxRetries, initialBackoffMs, and backoffMultiplier with automatic Dead Letter Queue routing on exhaustion.',
    icon: RefreshCw,
  },
  {
    title: 'Execution Tracking',
    description:
      'Inspect every execution attempt, duration, error message, and cursor-paginated structured logs from the control plane.',
    icon: Activity,
  },
  {
    title: 'Worker Coordination',
    description:
      'PostgreSQL heartbeat tracking and monotonic lease_epoch fencing prevent split-brain execution when a worker stalls or crashes.',
    icon: Server,
  },
  {
    title: 'Reliability & Security',
    description:
      'Transactional outbox dispatch eliminates dual-write drift, paired with SSRF-hardened HTTP webhook validation.',
    icon: ShieldCheck,
  },
  {
    title: 'PostgreSQL Source of Truth',
    description:
      'Redis accelerates priority dispatch while PostgreSQL remains the durable, auditable system of record for every state transition.',
    icon: Database,
  },
] as const;

const ILLUSTRATIVE_WORKERS = [
  {
    id: 'worker-01',
    status: 'ACTIVE',
    detail: 'Epoch 14 · 4 / 50 virtual threads',
    job: 'orders-db-sync (DATA_SYNC)',
  },
  {
    id: 'worker-02',
    status: 'ACTIVE',
    detail: 'Epoch 15 · 9 / 50 virtual threads',
    job: 'daily-reconciliation (REPORT_GENERATION)',
  },
  {
    id: 'worker-03',
    status: 'STANDBY',
    detail: 'Epoch 12 · 0 / 50 virtual threads',
    job: 'Ready for lease failover',
  },
] as const;

const DOC_SNIPPETS = [
  {
    title: 'Submit an Idempotent Job',
    endpoint: 'POST /api/v1/jobs',
    code: `{
  "name": "nightly-orders-sync",
  "jobType": "DATA_SYNC",
  "priority": "HIGH",
  "scheduleType": "IMMEDIATE",
  "maxRetries": 3,
  "payload": { "source": "orders-db", "destination": "warehouse" }
}`,
  },
  {
    title: 'Create a 6-Field Spring Cron Schedule',
    endpoint: 'POST /api/v1/schedules',
    code: `{
  "name": "hourly-reconciliation",
  "jobType": "REPORT_GENERATION",
  "cronExpression": "0 0 * * * *",
  "timezone": "UTC",
  "misfirePolicy": "FIRE_ONCE",
  "payload": {
    "reportType": "hourly-reconciliation",
    "format": "PDF",
    "title": "Hourly Reconciliation Report",
    "sections": [
      { "name": "Executive Summary", "type": "TEXT", "content": "Hourly summary." }
    ]
  }
}`,
  },
] as const;

const FAQS = [
  {
    q: 'How does RunWeave prevent duplicate job execution during worker crashes?',
    a: 'Every worker claim increments a monotonic lease_epoch in PostgreSQL. If a worker misses heartbeats, the lease reaper reclaims the job and increments the epoch, rejecting any late writes from the stale worker.',
  },
  {
    q: 'What cron format and misfire policies are supported?',
    a: 'Schedules use 6-field Spring cron expressions (second, minute, hour, day, month, weekday) with IANA timezones and support SKIP, FIRE_ONCE, and CATCH_UP misfire policies.',
  },
  {
    q: 'Is the Worker Playground connected to live backend workers?',
    a: 'No. The Playground is a clearly labelled local browser simulation designed to demonstrate lease fencing and failover behavior without mutating live backend state.',
  },
  {
    q: 'How do I access the live Control Plane?',
    a: 'Use Sign In or Get Started to authenticate with your RunWeave operator account and open the protected workspace at /app.',
  },
] as const;

export function LandingPage() {
  return (
    <div className="min-h-screen bg-[#fafaf9] text-stone-900 antialiased">
      <PublicNavbar />

      <main>
        {/* Hero Section */}
        <section className="border-b border-stone-200 bg-gradient-to-b from-white to-[#fafaf9] py-16 sm:py-24">
          <div className="mx-auto max-w-6xl px-4 sm:px-6 lg:px-8">
            <div className="max-w-3xl">
              <span className="inline-flex items-center gap-2 rounded-full border border-sky-600/20 bg-sky-50 px-3 py-1 font-mono text-xs font-medium text-sky-800">
                Distributed Job Orchestration Platform
              </span>
              <h1 className="mt-5 text-3xl font-semibold tracking-tight text-stone-950 sm:text-5xl sm:leading-[1.12]">
                Deterministic job orchestration built on PostgreSQL and Redis.
              </h1>
              <p className="mt-5 text-base leading-relaxed text-stone-600 sm:text-lg">
                RunWeave coordinates immediate, delayed, and recurring workloads with transactional
                outbox dispatch, monotonic lease fencing, and end-to-end execution observability.
              </p>

              <div className="mt-8 flex flex-wrap items-center gap-3">
                <Link
                  to="/register"
                  className="inline-flex items-center gap-2 rounded-md bg-stone-900 px-5 py-2.5 text-sm font-medium text-white shadow-sm transition-colors hover:bg-stone-800"
                >
                  Get Started
                  <ArrowRight className="h-4 w-4" aria-hidden="true" />
                </Link>
                <Link
                  to="/login"
                  className="inline-flex items-center rounded-md border border-stone-300 bg-white px-5 py-2.5 text-sm font-medium text-stone-800 transition-colors hover:bg-stone-100"
                >
                  Sign In
                </Link>
                <Link
                  to="/playground"
                  className="inline-flex items-center rounded-md px-4 py-2.5 text-sm font-medium text-sky-700 transition-colors hover:bg-sky-50"
                >
                  Explore Playground
                </Link>
              </div>

              <div className="mt-10 flex flex-wrap gap-2">
                {[
                  'Java 21 Virtual Threads',
                  'Transactional Outbox',
                  'Monotonic Lease Epoch',
                  '6-Field Spring Cron',
                ].map((item) => (
                  <span
                    key={item}
                    className="rounded border border-stone-200 bg-white px-2.5 py-1 font-mono text-xs text-stone-600"
                  >
                    {item}
                  </span>
                ))}
              </div>
            </div>
          </div>
        </section>

        {/* Architecture Visualization */}
        <section id="architecture" className="border-b border-stone-200 py-16 sm:py-20">
          <div className="mx-auto max-w-6xl px-4 sm:px-6 lg:px-8">
            <div className="max-w-2xl">
              <p className="font-mono text-xs font-medium uppercase tracking-wider text-sky-700">
                Architecture
              </p>
              <h2 className="mt-2 text-2xl font-semibold tracking-tight text-stone-950 sm:text-3xl">
                API → Scheduler → Queue → Workers → Results
              </h2>
              <p className="mt-3 text-sm leading-relaxed text-stone-600">
                Every stage separates durable state transitions in PostgreSQL from low-latency
                dispatch in Redis.
              </p>
            </div>

            <div className="mt-10 grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-5">
              {ARCHITECTURE_STAGES.map((stage, idx) => {
                const Icon = stage.icon;
                return (
                  <div
                    key={stage.name}
                    className="relative flex flex-col justify-between rounded-lg border border-stone-200 bg-white p-5 shadow-xs"
                  >
                    <div>
                      <div className="flex items-center justify-between">
                        <span className="font-mono text-xs font-semibold text-sky-700">
                          {stage.step}
                        </span>
                        <Icon className="h-4 w-4 text-stone-500" aria-hidden="true" />
                      </div>
                      <h3 className="mt-3 text-base font-semibold text-stone-900">{stage.name}</h3>
                      <p className="font-mono text-[11px] text-stone-500">{stage.subtitle}</p>
                      <p className="mt-2.5 text-xs leading-relaxed text-stone-600">
                        {stage.description}
                      </p>
                    </div>
                    {idx < ARCHITECTURE_STAGES.length - 1 && (
                      <div
                        aria-hidden="true"
                        className="mt-4 hidden items-center font-mono text-[11px] text-stone-400 lg:flex"
                      >
                        Next stage →
                      </div>
                    )}
                  </div>
                );
              })}
            </div>
          </div>
        </section>

        {/* Features Section */}
        <section id="features" className="border-b border-stone-200 bg-white py-16 sm:py-20">
          <div className="mx-auto max-w-6xl px-4 sm:px-6 lg:px-8">
            <div className="max-w-2xl">
              <p className="font-mono text-xs font-medium uppercase tracking-wider text-sky-700">
                Capabilities
              </p>
              <h2 className="mt-2 text-2xl font-semibold tracking-tight text-stone-950 sm:text-3xl">
                Built for resilient background execution
              </h2>
              <p className="mt-3 text-sm leading-relaxed text-stone-600">
                From cron scheduling and exponential retries to worker lease fencing and Dead Letter
                Queue replay.
              </p>
            </div>

            <div className="mt-10 grid grid-cols-1 gap-5 sm:grid-cols-2 lg:grid-cols-3">
              {FEATURES.map((feature) => {
                const Icon = feature.icon;
                return (
                  <article
                    key={feature.title}
                    className="rounded-lg border border-stone-200 bg-[#fafaf9] p-5"
                  >
                    <div className="flex h-9 w-9 items-center justify-center rounded-md border border-stone-200 bg-white text-sky-700">
                      <Icon className="h-4 w-4" aria-hidden="true" />
                    </div>
                    <h3 className="mt-4 text-base font-semibold text-stone-900">{feature.title}</h3>
                    <p className="mt-2 text-sm leading-relaxed text-stone-600">
                      {feature.description}
                    </p>
                  </article>
                );
              })}
            </div>
          </div>
        </section>

        {/* Worker Playground Preview */}
        <section className="border-b border-stone-200 py-16 sm:py-20">
          <div className="mx-auto max-w-6xl px-4 sm:px-6 lg:px-8">
            <div className="flex flex-wrap items-end justify-between gap-4">
              <div className="max-w-2xl">
                <p className="font-mono text-xs font-medium uppercase tracking-wider text-sky-700">
                  Worker Playground Preview
                </p>
                <h2 className="mt-2 text-2xl font-semibold tracking-tight text-stone-950 sm:text-3xl">
                  Inspect lease fencing in action
                </h2>
                <p className="mt-2 text-sm text-stone-600">
                  Illustrative worker fleet cards below. Launch the interactive simulation to test
                  worker crash failover locally in your browser.
                </p>
              </div>
              <Link
                to="/playground"
                className="inline-flex items-center gap-2 rounded-md border border-stone-300 bg-white px-4 py-2 text-sm font-medium text-stone-900 shadow-xs transition-colors hover:bg-stone-100"
              >
                Open Interactive Playground
                <ArrowRight className="h-4 w-4" aria-hidden="true" />
              </Link>
            </div>

            <div className="mt-8 rounded-lg border border-stone-200 bg-white p-5 shadow-xs">
              <div className="mb-4 flex flex-wrap items-center justify-between gap-2 border-b border-stone-200 pb-3">
                <span className="font-mono text-xs font-medium text-stone-700">
                  Cluster Pool · Illustrative Preview
                </span>
                <span className="rounded border border-amber-300 bg-amber-50 px-2 py-0.5 font-mono text-[11px] font-medium text-amber-800">
                  SIMULATED PREVIEW · NO LIVE BACKEND
                </span>
              </div>
              <div className="grid grid-cols-1 gap-4 md:grid-cols-3">
                {ILLUSTRATIVE_WORKERS.map((worker) => (
                  <div
                    key={worker.id}
                    className="rounded-md border border-stone-200 bg-[#fafaf9] p-4"
                  >
                    <div className="flex items-center justify-between">
                      <span className="font-mono text-sm font-semibold text-stone-900">
                        {worker.id}
                      </span>
                      <span
                        className={`rounded border px-2 py-0.5 font-mono text-[11px] font-medium ${
                          worker.status === 'ACTIVE'
                            ? 'border-emerald-300 bg-emerald-50 text-emerald-800'
                            : 'border-stone-300 bg-stone-100 text-stone-700'
                        }`}
                      >
                        {worker.status}
                      </span>
                    </div>
                    <p className="mt-2 font-mono text-xs text-stone-500">{worker.detail}</p>
                    <p className="mt-3 border-t border-stone-200 pt-2 font-mono text-xs text-stone-700">
                      {worker.job}
                    </p>
                  </div>
                ))}
              </div>
            </div>
          </div>
        </section>

        {/* Documentation & FAQ */}
        <section id="documentation" className="py-16 sm:py-20">
          <div className="mx-auto max-w-6xl px-4 sm:px-6 lg:px-8">
            <div className="grid grid-cols-1 gap-12 lg:grid-cols-12">
              <div className="lg:col-span-6">
                <p className="font-mono text-xs font-medium uppercase tracking-wider text-sky-700">
                  Documentation
                </p>
                <h2 className="mt-2 text-2xl font-semibold tracking-tight text-stone-950">
                  Clean REST contracts
                </h2>
                <p className="mt-2 text-sm text-stone-600">
                  Submit jobs and recurring cron schedules with RFC 7807 validation errors and
                  idempotency headers.
                </p>

                <div className="mt-6 space-y-4">
                  {DOC_SNIPPETS.map((snippet) => (
                    <div
                      key={snippet.endpoint}
                      className="rounded-lg border border-stone-200 bg-white p-4"
                    >
                      <div className="flex items-center justify-between gap-2">
                        <h3 className="text-sm font-semibold text-stone-900">{snippet.title}</h3>
                        <code className="font-mono text-xs text-sky-700">{snippet.endpoint}</code>
                      </div>
                      <pre className="mt-3 overflow-x-auto rounded border border-stone-200 bg-stone-50 p-3 font-mono text-xs text-stone-800">
                        {snippet.code}
                      </pre>
                    </div>
                  ))}
                </div>
              </div>

              <div id="faq" className="lg:col-span-6">
                <p className="font-mono text-xs font-medium uppercase tracking-wider text-sky-700">
                  FAQ
                </p>
                <h2 className="mt-2 text-2xl font-semibold tracking-tight text-stone-950">
                  Operational details
                </h2>
                <div className="mt-6 divide-y divide-stone-200 rounded-lg border border-stone-200 bg-white">
                  {FAQS.map((item) => (
                    <div key={item.q} className="p-5">
                      <h3 className="text-sm font-semibold text-stone-900">{item.q}</h3>
                      <p className="mt-2 text-sm leading-relaxed text-stone-600">{item.a}</p>
                    </div>
                  ))}
                </div>
              </div>
            </div>
          </div>
        </section>
      </main>

      <PublicFooter />
    </div>
  );
}
