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
let refreshAbortController: AbortController | null = null;
// Increments on any token rotation OR session reset; used to detect fresh tokens within a session.
let authEpoch = 0;
// Increments ONLY on login/logout/session reset; prevents cross-session token reuse.
let sessionEpoch = 0;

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

function writeRefreshTokenStorage(refreshToken: string | null): void {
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

function applyRefreshedTokens(accessToken: string, refreshToken: string): void {
  authEpoch += 1;
  inMemoryAccessToken = accessToken;
  writeRefreshTokenStorage(refreshToken);
}

export function setAuthTokens(accessToken: string | null, refreshToken: string | null): void {
  sessionEpoch += 1;
  authEpoch += 1;
  inMemoryAccessToken = accessToken;
  writeRefreshTokenStorage(refreshToken);
}

export function clearAuthTokens(): void {
  setAuthTokens(null, null);
  refreshAbortController?.abort();
  refreshAbortController = null;
  refreshInFlight = null;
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

function defaultStatusDetail(status: number, fallbackText: string): string {
  if (status === 401) {
    return 'Authentication required or session expired. Please sign in again.';
  }
  if (status === 403) {
    return 'You do not have permission to perform this action.';
  }
  if (status === 404) {
    return 'The requested resource was not found or is not ready.';
  }
  return fallbackText;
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

  const fallbackText = response.statusText || `Request failed with status ${response.status}`;
  return new ApiProblemError({
    status: payload?.status ?? response.status,
    title: payload?.title ?? (response.statusText || `HTTP ${response.status}`),
    detail: payload?.detail ?? defaultStatusDetail(response.status, fallbackText),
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

  const startSessionEpoch = sessionEpoch;
  const controller = new AbortController();
  refreshAbortController = controller;

  const currentRefreshPromise = (async () => {
    const refreshToken = getStoredRefreshToken();
    if (!refreshToken || startSessionEpoch !== sessionEpoch) {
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
        signal: controller.signal,
      });

      if (!response.ok || startSessionEpoch !== sessionEpoch) {
        return null;
      }

      const data = (await response.json()) as AuthResponse;
      if (startSessionEpoch !== sessionEpoch) {
        return null;
      }
      applyRefreshedTokens(data.accessToken, data.refreshToken);
      return data.accessToken;
    } catch {
      return null;
    }
  })().finally(() => {
    if (refreshAbortController === controller) {
      refreshAbortController = null;
    }
    if (refreshInFlight === currentRefreshPromise) {
      refreshInFlight = null;
    }
  });

  refreshInFlight = currentRefreshPromise;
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
  accept?: string;
}

export interface ApiBlobResponse {
  blob: Blob;
  filename: string | null;
  contentType: string | null;
}

export function parseContentDispositionFilename(headerValue: string | null): string | null {
  if (!headerValue) {
    return null;
  }

  const extMatch = /filename\*\s*=\s*(?:UTF-8''|utf-8'')([^;\r\n]+)/i.exec(headerValue);
  if (extMatch?.[1]) {
    const raw = extMatch[1].trim().replace(/^"(.*)"$/, '$1');
    try {
      const decoded = decodeURIComponent(raw);
      const safe = sanitizeDownloadFilename(decoded);
      if (safe) {
        return safe;
      }
    } catch {
      // Ignore malformed percent-encoding and fall back to quoted/plain filename
    }
  }

  const quotedMatch = /filename\s*=\s*"([^"\r\n]+)"/i.exec(headerValue);
  if (quotedMatch?.[1]) {
    return sanitizeDownloadFilename(quotedMatch[1]);
  }

  const plainMatch = /filename\s*=\s*([^;\r\n]+)/i.exec(headerValue);
  if (plainMatch?.[1]) {
    return sanitizeDownloadFilename(plainMatch[1].trim());
  }

  return null;
}

function sanitizeDownloadFilename(name: string): string | null {
  const base = name.split(/[/\\]/).pop()?.trim() ?? '';
  return base.length > 0 ? base : null;
}

async function fetchAuthenticatedResponse(
  path: string,
  options: ApiRequestOptions,
  alreadyRetried: boolean,
): Promise<Response> {
  const method = options.method ?? 'GET';
  const url = joinApiUrl(path);
  const headers: Record<string, string> = {
    Accept: options.accept ?? 'application/json, application/problem+json',
    ...options.headers,
  };

  if (options.body !== undefined) {
    headers['Content-Type'] = 'application/json';
  }

  const requestSessionEpoch = sessionEpoch;
  const requestAuthEpoch = authEpoch;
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
    if (sessionEpoch !== requestSessionEpoch) {
      throw await buildApiProblemError(response);
    }

    // Another concurrent request already completed refresh within this session; retry once with the fresh token.
    if (authEpoch !== requestAuthEpoch && inMemoryAccessToken) {
      return fetchAuthenticatedResponse(path, options, true);
    }

    const epochBeforeRefresh = authEpoch;
    const newAccessToken = await executeSingleFlightRefresh();
    if (sessionEpoch !== requestSessionEpoch) {
      throw await buildApiProblemError(response);
    }
    if (newAccessToken && authEpoch !== requestAuthEpoch) {
      return fetchAuthenticatedResponse(path, options, true);
    }
    if (authEpoch === epochBeforeRefresh) {
      clearAuthTokens();
      onSessionExpiredCallback?.();
    }
    throw await buildApiProblemError(response);
  }

  if (!response.ok) {
    throw await buildApiProblemError(response);
  }

  return response;
}

export async function apiRequest<T>(path: string, options: ApiRequestOptions = {}): Promise<T> {
  const response = await fetchAuthenticatedResponse(path, options, false);
  if (response.status === 204) {
    return undefined as T;
  }

  const text = await response.text();
  if (!text) {
    return undefined as T;
  }
  return JSON.parse(text) as T;
}

export async function apiBlobRequest(
  path: string,
  options: ApiRequestOptions = {},
): Promise<ApiBlobResponse> {
  const response = await fetchAuthenticatedResponse(
    path,
    { ...options, accept: options.accept ?? '*/*' },
    false,
  );
  const blob = await response.blob();
  return {
    blob,
    filename: parseContentDispositionFilename(response.headers.get('Content-Disposition')),
    contentType: response.headers.get('Content-Type'),
  };
}

