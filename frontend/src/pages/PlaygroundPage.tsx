import { useState } from 'react';
import { Link } from 'react-router-dom';
import { AlertCircle, ArrowRight, Play, RotateCcw, ServerCrash } from 'lucide-react';
import { PublicFooter, PublicNavbar } from '../components/public/PublicLayout';

type SimJobType = 'DATA_SYNC' | 'REPORT_GENERATION';

export function PlaygroundPage() {
  const [crashSimulated, setCrashSimulated] = useState(false);
  const [selectedJobType, setSelectedJobType] = useState<SimJobType>('DATA_SYNC');
  const [epoch, setEpoch] = useState(15);

  const workers = [
    {
      id: 'worker-01',
      status: 'ACTIVE' as const,
      role: `Lease epoch ${epoch - 1} · Ready`,
    },
    {
      id: 'worker-02',
      status: crashSimulated ? ('OFFLINE' as const) : ('ACTIVE' as const),
      role: crashSimulated
        ? 'Heartbeat expired · Lease reclaimed'
        : `Executing ${selectedJobType} · Epoch ${epoch}`,
    },
    {
      id: 'worker-03',
      status: 'ACTIVE' as const,
      role: crashSimulated
        ? `Failover claimed · Epoch ${epoch + 1}`
        : 'Standby · 50 virtual thread slots',
    },
  ];

  const traceText = crashSimulated
    ? `lease_reaper -> RETRY_SCHEDULED -> worker-03 claimed ${selectedJobType} (epoch ${epoch + 1})`
    : `PostgreSQL claim (epoch ${epoch}) -> worker-02 executing ${selectedJobType} -> COMPLETED`;

  const handleSimulateCrash = () => {
    setCrashSimulated((prev) => !prev);
  };

  const handleRunNewJob = () => {
    setCrashSimulated(false);
    setEpoch((prev) => prev + 1);
  };

  const handleReset = () => {
    setCrashSimulated(false);
    setEpoch(15);
  };

  return (
    <div className="min-h-screen bg-[#fafaf9] text-stone-900 antialiased">
      <PublicNavbar />

      <main className="mx-auto max-w-6xl px-4 py-12 sm:px-6 lg:px-8">
        <div className="rounded-lg border border-amber-300 bg-amber-50 px-4 py-3 text-xs text-amber-900">
          <div className="flex items-start gap-2.5">
            <AlertCircle className="mt-0.5 h-4 w-4 shrink-0 text-amber-700" aria-hidden="true" />
            <div>
              <p className="font-semibold">
                Demo Simulation (Anonymous) — Not Connected to Live Backend Workers
              </p>
              <p className="mt-0.5 text-amber-800">
                This public demo runs entirely in browser memory with zero API calls. To submit
                actual jobs and inspect live worker execution, open the{' '}
                <Link to="/app/playground" className="font-medium underline">
                  authenticated Playground
                </Link>{' '}
                or{' '}
                <Link to="/register" className="font-medium underline">
                  create an operator account
                </Link>
                .
              </p>
            </div>
          </div>
        </div>

        <div className="mt-8 flex flex-wrap items-end justify-between gap-4">
          <div>
            <p className="font-mono text-xs font-medium uppercase tracking-wider text-sky-700">
              Interactive Simulation
            </p>
            <h1 className="mt-1 text-2xl font-semibold tracking-tight text-stone-950 sm:text-3xl">
              Worker Lease & Failover Playground
            </h1>
            <p className="mt-2 max-w-2xl text-sm text-stone-600">
              Simulate a worker crash to observe how RunWeave&apos;s monotonic{' '}
              <code className="font-mono text-stone-900">lease_epoch</code> fencing prevents
              split-brain execution and routes recovery to a standby node.
            </p>
          </div>
          <span className="rounded border border-stone-300 bg-white px-2.5 py-1 font-mono text-xs text-stone-700">
            LOCAL SIMULATION · 0 API CALLS
          </span>
        </div>

        <section className="mt-8 rounded-lg border border-stone-200 bg-white p-6 shadow-xs">
          <div className="flex flex-wrap items-center justify-between gap-4 border-b border-stone-200 pb-4">
            <div className="flex flex-wrap items-center gap-3">
              <label
                htmlFor="sim-job-type"
                className="font-mono text-xs font-medium text-stone-700"
              >
                Simulated Job Type:
              </label>
              <select
                id="sim-job-type"
                value={selectedJobType}
                onChange={(e) => setSelectedJobType(e.target.value as SimJobType)}
                className="h-8 rounded border border-stone-300 bg-[#fafaf9] px-2.5 font-mono text-xs text-stone-900"
              >
                <option value="DATA_SYNC">DATA_SYNC</option>
                <option value="REPORT_GENERATION">REPORT_GENERATION</option>
              </select>
            </div>

            <div className="flex flex-wrap items-center gap-2">
              <button
                type="button"
                onClick={handleRunNewJob}
                className="inline-flex items-center gap-1.5 rounded-md border border-stone-300 bg-white px-3 py-1.5 text-xs font-medium text-stone-800 hover:bg-stone-100 cursor-pointer"
              >
                <Play className="h-3.5 w-3.5 text-sky-700" aria-hidden="true" />
                Dispatch Simulated Job
              </button>
              <button
                type="button"
                aria-pressed={crashSimulated}
                onClick={handleSimulateCrash}
                className={`inline-flex items-center gap-1.5 rounded-md px-3 py-1.5 text-xs font-medium cursor-pointer ${
                  crashSimulated
                    ? 'bg-red-600 text-white hover:bg-red-700'
                    : 'border border-stone-300 bg-white text-stone-800 hover:bg-stone-100'
                }`}
              >
                <ServerCrash className="h-3.5 w-3.5" aria-hidden="true" />
                {crashSimulated ? 'Restore worker-02' : 'Simulate Worker Crash'}
              </button>
              <button
                type="button"
                onClick={handleReset}
                disabled={!crashSimulated && epoch === 15}
                className="inline-flex items-center gap-1.5 rounded-md px-3 py-1.5 text-xs font-medium text-stone-600 hover:bg-stone-100 disabled:opacity-40 cursor-pointer"
              >
                <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
                Reset
              </button>
            </div>
          </div>

          <div className="mt-6 grid grid-cols-1 gap-4 md:grid-cols-3">
            {workers.map((worker) => {
              const isFailoverTarget = crashSimulated && worker.id === 'worker-03';
              return (
                <div
                  key={worker.id}
                  data-testid={`playground-${worker.id}`}
                  className={`rounded-md border p-4 ${
                    worker.status === 'OFFLINE'
                      ? 'border-red-300 bg-red-50/70'
                      : isFailoverTarget
                        ? 'border-sky-400 bg-sky-50/60'
                        : 'border-stone-200 bg-[#fafaf9]'
                  }`}
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-mono text-sm font-semibold text-stone-900">
                      {worker.id}
                      {isFailoverTarget && (
                        <span className="ml-2 font-mono text-[10px] font-semibold text-sky-700">
                          FAILOVER TARGET
                        </span>
                      )}
                    </span>
                    <span
                      className={`rounded border px-2 py-0.5 font-mono text-[11px] font-medium ${
                        worker.status === 'OFFLINE'
                          ? 'border-red-300 bg-red-100 text-red-800'
                          : 'border-emerald-300 bg-emerald-50 text-emerald-800'
                      }`}
                    >
                      {worker.status}
                    </span>
                  </div>
                  <p className="mt-2 font-mono text-xs text-stone-600">{worker.role}</p>
                </div>
              );
            })}
          </div>

          <div className="mt-5 rounded-md border border-stone-200 bg-stone-50 px-4 py-3">
            <div className="flex items-center gap-2 text-xs text-stone-700">
              <ArrowRight className="h-3.5 w-3.5 shrink-0 text-sky-700" aria-hidden="true" />
              <span className="font-mono font-semibold text-stone-900">Simulated Trace:</span>
              <span className="font-mono tabular-nums" data-testid="playground-trace">
                {traceText}
              </span>
            </div>
          </div>
        </section>
      </main>

      <PublicFooter />
    </div>
  );
}
