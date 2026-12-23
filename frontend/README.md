# RunWeave Frontend

Precision Control Plane UI for RunWeave, built with React 18, TypeScript (strict mode), Vite, React Router v7, TanStack Query v5, and Tailwind CSS v4.

## Requirements

- Node.js 26 LTS (see `.nvmrc` and `package.json` `engines`)
- Running RunWeave Backend on `http://localhost:8080` (for live API/Actuator proxying)

## Environment Configuration

Copy `.env.example` to `.env.local` if customization is needed:

- `VITE_API_BASE_URL=/api` — Base prefix for `/v1/*` API calls (proxied to `http://localhost:8080` by Vite).
- `VITE_DEMO_EMAIL=` — Optional email helper for the recruiter sign-in screen. Never configure passwords or secrets in `VITE_*` variables.

## Scripts

```bash
npm install
npm run dev
npm run typecheck
npm run lint
npm test
npm run build
```

## Notes on Multi-Tab Session Behavior

The backend issues rotating single-use refresh tokens (`POST /api/v1/auth/refresh`). Access tokens are stored in memory only and refresh tokens in `sessionStorage` per tab, so tabs do not share refresh tokens. Explicit logout or session invalidation in one tab notifies other open tabs via `BroadcastChannel("runweave-auth")` (`LOGOUT` / `SESSION_INVALIDATED`) without transmitting tokens or credentials.

