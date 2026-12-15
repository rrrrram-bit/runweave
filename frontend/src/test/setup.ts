import '@testing-library/jest-dom/vitest';
import { cleanup } from '@testing-library/react';
import { afterAll, afterEach, beforeAll } from 'vitest';
import { clearAuthTokens } from '../api/client';
import { server } from './mswHandlers';

beforeAll(() => {
  server.listen({ onUnhandledRequest: 'error' });
});

afterEach(() => {
  cleanup();
  server.resetHandlers();
  clearAuthTokens();
  window.sessionStorage.clear();
});

afterAll(() => {
  server.close();
});

