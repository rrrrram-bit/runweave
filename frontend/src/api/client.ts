import type { AuthResponse, ProblemDetailPayload } from './types';

export const REFRESH_TOKEN_STORAGE_KEY = 'runweave.refreshToken';

const DEFAULT_API_BASE_URL = '/api';

const AUTH_NO_REFRESH_PATHS = new Set([
  '/v1/auth/login',
  '/v1/auth/register',
  '/v1/auth/refresh',
  '/v1/auth/logout',
]);

export class ApiProblemError extends Error {
  readonly status: number;
  readonly title: string;
  readonly detail: string;
  readonly type: string;
  readonly instance?: string;
  readonly validationErrors?: Record<string, string>;
  readonly retryAfterSeconds?: number;
  readonly isNetworkError: boolean;

  constructor(params: {
    status: number;
    title: string;
    detail: string;
    type?: string;
    instance?: string;
    validationErrors?: Record<string, string>;
    retryAfterSeconds?: number;
    isNetworkError?: boolean;
  }) {
    super(params.detail || params.title);
    this.name = 'ApiProblemError';
    this.status = params.status;
    this.title = params.title;
    this.detail = params.detail;
    this.type = params.type ?? 'about:blank';
    this.instance = params.instance;
    this.validationErrors = params.validationErrors;
    this.retryAfterSeconds = params.retryAfterSeconds;
    this.isNetworkError = params.isNetworkError ?? false;
  }
}

export function getApiBaseUrl(): string {
  const configured = import.meta.env.VITE_API_BASE_URL;
  if (typeof configured === 'string' && configured.trim().length > 0) {
    return configured.trim().replace(/\/+$/, '');
  }
  return DEFAULT_API_BASE_URL;
}

export function joinApiUrl(path: string, baseUrl: string = getApiBaseUrl()): string {
  const cleanBase = baseUrl.replace(/\/+$/, '');
  const cleanPath = path.startsWith('/') ? path : `/${path}`;
  if (cleanBase.endsWith('/api') && cleanPath.startsWith('/api/')) {
    return `${cleanBase}${cleanPath.slice(4)}`;
  }
  return `${cleanBase}${cleanPath}`;
}

export function resolveActuatorUrl(path: string): string {
  const cleanPath = path.startsWith('/') ? path : `/${path}`;
  const baseUrl = getApiBaseUrl();
  if (baseUrl.startsWith('http://') || baseUrl.startsWith('https://')) {
    try {
      const parsed = new URL(baseUrl);
      return `${parsed.origin}${cleanPath}`;
    } catch {
      return cleanPath;
    }
  }
  return cleanPath;
}

// Token storage: access token in memory ONLY; refresh token in sessionStorage ONLY
let inMemoryAccessToken: string | null = null;
let onSessionExpiredCallback: (() => void) | null = null;
let refreshInFlight: Promise<string | null> | null = null;

export function getAccessToken(): string | null {
  return inMemoryAccessToken;
}

export function getStoredRefreshToken(): string | null {
  try {
    return window.sessionStorage.getItem(REFRESH_TOKEN_STORAGE_KEY);
  } catch {
    return null;
  }
}

export function setAuthTokens(accessToken: string | null, refreshToken: string | null): void {
  inMemoryAccessToken = accessToken;
  try {
    if (refreshToken) {
      window.sessionStorage.setItem(REFRESH_TOKEN_STORAGE_KEY, refreshToken);
    } else {
      window.sessionStorage.removeItem(REFRESH_TOKEN_STORAGE_KEY);
    }
  } catch {
    // Ignore storage unavailability in restricted contexts
  }
}

export function clearAuthTokens(): void {
  setAuthTokens(null, null);
}

export function registerSessionExpiredHandler(handler: (() => void) | null): void {
  onSessionExpiredCallback = handler;
}

function parseRetryAfter(headerValue: string | null): number | undefined {
  if (!headerValue) {
    return undefined;
  }
  const parsed = Number.parseInt(headerValue, 10);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : undefined;
}

async function buildApiProblemError(response: Response): Promise<ApiProblemError> {
  const retryAfterSeconds = parseRetryAfter(response.headers.get('Retry-After'));
  let payload: ProblemDetailPayload | null = null;
  try {
    const text = await response.text();
    if (text) {
      payload = JSON.parse(text) as ProblemDetailPayload;
    }
  } catch {
    payload = null;
  }

  return new ApiProblemError({
    status: payload?.status ?? response.status,
    title: payload?.title ?? (response.statusText || `HTTP ${response.status}`),
    detail: payload?.detail ?? (response.statusText || `Request failed with status ${response.status}`),
    type: payload?.type,
    instance: payload?.instance,
    validationErrors: payload?.errors,
    retryAfterSeconds,
  });
}

async function executeSingleFlightRefresh(): Promise<string | null> {
  if (refreshInFlight) {
    return refreshInFlight;
  }

  refreshInFlight = (async () => {
    const refreshToken = getStoredRefreshToken();
    if (!refreshToken) {
      return null;
    }

    try {
      const response = await fetch(joinApiUrl('/v1/auth/refresh'), {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Accept: 'application/json, application/problem+json',
        },
        body: JSON.stringify({ refreshToken }),
      });

      if (!response.ok) {
        return null;
      }

      const data = (await response.json()) as AuthResponse;
      setAuthTokens(data.accessToken, data.refreshToken);
      return data.accessToken;
    } catch {
      return null;
    }
  })().finally(() => {
    refreshInFlight = null;
  });

  return refreshInFlight;
}

export async function refreshAccessTokenSingleFlight(): Promise<string | null> {
  return executeSingleFlightRefresh();
}

export interface ApiRequestOptions {
  method?: 'GET' | 'POST' | 'PUT' | 'DELETE';
  body?: unknown;
  headers?: Record<string, string>;
  signal?: AbortSignal;
  skipAuth?: boolean;
}

async function requestInternal<T>(
  path: string,
  options: ApiRequestOptions,
  alreadyRetried: boolean,
): Promise<T> {
  const method = options.method ?? 'GET';
  const url = joinApiUrl(path);
  const headers: Record<string, string> = {
    Accept: 'application/json, application/problem+json',
    ...options.headers,
  };

  if (options.body !== undefined) {
    headers['Content-Type'] = 'application/json';
  }

  if (!options.skipAuth && inMemoryAccessToken) {
    headers.Authorization = `Bearer ${inMemoryAccessToken}`;
  }

  let response: Response;
  try {
    response = await fetch(url, {
      method,
      headers,
      body: options.body !== undefined ? JSON.stringify(options.body) : undefined,
      signal: options.signal,
    });
  } catch (err) {
    throw new ApiProblemError({
      status: 0,
      title: 'Network Error',
      detail: err instanceof Error ? err.message : 'Unable to reach RunWeave API',
      isNetworkError: true,
    });
  }

  const normalizedPath = path.startsWith('/') ? path : `/${path}`;
  const isRefreshEligible =
    response.status === 401 &&
    !alreadyRetried &&
    !options.skipAuth &&
    !AUTH_NO_REFRESH_PATHS.has(normalizedPath);

  if (isRefreshEligible) {
    const newAccessToken = await executeSingleFlightRefresh();
    if (newAccessToken) {
      return requestInternal<T>(path, options, true);
    }
    clearAuthTokens();
    onSessionExpiredCallback?.();
    throw await buildApiProblemError(response);
  }

  if (!response.ok) {
    throw await buildApiProblemError(response);
  }

  if (response.status === 204) {
    return undefined as T;
  }

  const text = await response.text();
  if (!text) {
    return undefined as T;
  }
  return JSON.parse(text) as T;
}

export function apiRequest<T>(path: string, options: ApiRequestOptions = {}): Promise<T> {
  return requestInternal<T>(path, options, false);
}

