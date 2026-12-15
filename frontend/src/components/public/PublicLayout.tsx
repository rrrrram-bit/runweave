import { useState } from 'react';
import { Link } from 'react-router-dom';
import { Layers, Menu, X } from 'lucide-react';

export function PublicNavbar() {
  const [mobileOpen, setMobileOpen] = useState(false);

  return (
    <header className="sticky top-0 z-40 border-b border-stone-200/90 bg-[#fafaf9]/90 backdrop-blur-md">
      <div className="mx-auto flex h-16 max-w-6xl items-center justify-between gap-4 px-4 sm:px-6 lg:px-8">
        <Link to="/" className="flex items-center gap-2.5 text-stone-900">
          <div className="flex h-8 w-8 items-center justify-center rounded-md border border-sky-600/25 bg-sky-50 text-sky-700">
            <Layers className="h-4 w-4" aria-hidden="true" />
          </div>
          <span className="font-mono text-base font-semibold tracking-tight">RunWeave</span>
        </Link>

        <nav
          aria-label="Public navigation"
          className="hidden items-center gap-7 text-sm font-medium text-stone-600 md:flex"
        >
          <a href="/#features" className="transition-colors hover:text-stone-900">
            Features
          </a>
          <a href="/#architecture" className="transition-colors hover:text-stone-900">
            Architecture
          </a>
          <Link to="/playground" className="transition-colors hover:text-stone-900">
            Playground
          </Link>
          <a href="/#documentation" className="transition-colors hover:text-stone-900">
            Documentation
          </a>
        </nav>

        <div className="hidden items-center gap-3 md:flex">
          <Link
            to="/login"
            className="rounded-md px-3 py-1.5 text-sm font-medium text-stone-700 transition-colors hover:bg-stone-200/60 hover:text-stone-900"
          >
            Sign In
          </Link>
          <Link
            to="/register"
            className="rounded-md bg-stone-900 px-3.5 py-1.5 text-sm font-medium text-white shadow-sm transition-colors hover:bg-stone-800"
          >
            Get Started
          </Link>
        </div>

        <button
          type="button"
          onClick={() => setMobileOpen((prev) => !prev)}
          aria-label={mobileOpen ? 'Close navigation menu' : 'Open navigation menu'}
          aria-expanded={mobileOpen}
          className="inline-flex rounded-md border border-stone-200 bg-white p-2 text-stone-700 hover:bg-stone-100 md:hidden cursor-pointer"
        >
          {mobileOpen ? (
            <X className="h-4 w-4" aria-hidden="true" />
          ) : (
            <Menu className="h-4 w-4" aria-hidden="true" />
          )}
        </button>
      </div>

      {mobileOpen && (
        <div className="border-t border-stone-200 bg-[#fafaf9] px-4 py-4 md:hidden">
          <nav aria-label="Mobile public navigation" className="flex flex-col space-y-3 text-sm">
            <a
              href="/#features"
              onClick={() => setMobileOpen(false)}
              className="font-medium text-stone-700 hover:text-stone-900"
            >
              Features
            </a>
            <a
              href="/#architecture"
              onClick={() => setMobileOpen(false)}
              className="font-medium text-stone-700 hover:text-stone-900"
            >
              Architecture
            </a>
            <Link
              to="/playground"
              onClick={() => setMobileOpen(false)}
              className="font-medium text-stone-700 hover:text-stone-900"
            >
              Playground
            </Link>
            <a
              href="/#documentation"
              onClick={() => setMobileOpen(false)}
              className="font-medium text-stone-700 hover:text-stone-900"
            >
              Documentation
            </a>
            <div className="flex flex-col gap-2 border-t border-stone-200 pt-3">
              <Link
                to="/login"
                onClick={() => setMobileOpen(false)}
                className="rounded-md border border-stone-300 bg-white px-3 py-2 text-center font-medium text-stone-800 hover:bg-stone-100"
              >
                Sign In
              </Link>
              <Link
                to="/register"
                onClick={() => setMobileOpen(false)}
                className="rounded-md bg-stone-900 px-3 py-2 text-center font-medium text-white hover:bg-stone-800"
              >
                Get Started
              </Link>
            </div>
          </nav>
        </div>
      )}
    </header>
  );
}

export function PublicFooter() {
  return (
    <footer className="border-t border-stone-200 bg-white py-10">
      <div className="mx-auto flex max-w-6xl flex-col justify-between gap-6 px-4 sm:flex-row sm:items-center sm:px-6 lg:px-8">
        <div>
          <div className="flex items-center gap-2 text-stone-900">
            <Layers className="h-4 w-4 text-sky-700" aria-hidden="true" />
            <span className="font-mono text-sm font-semibold">RunWeave</span>
          </div>
          <p className="mt-1.5 text-xs text-stone-500">
            Distributed job orchestration with PostgreSQL lease fencing, transactional outbox
            dispatch, and Redis priority queues.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-5 text-xs font-medium text-stone-600">
          <a href="/#features" className="hover:text-stone-900">
            Features
          </a>
          <a href="/#architecture" className="hover:text-stone-900">
            Architecture
          </a>
          <Link to="/playground" className="hover:text-stone-900">
            Playground
          </Link>
          <a href="/#documentation" className="hover:text-stone-900">
            Documentation
          </a>
          <Link to="/login" className="hover:text-stone-900">
            Sign In
          </Link>
          <Link to="/register" className="hover:text-stone-900">
            Get Started
          </Link>
        </div>
      </div>
    </footer>
  );
}
