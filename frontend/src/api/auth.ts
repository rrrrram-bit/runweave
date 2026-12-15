import { apiRequest } from './client';
import type {
  AuthResponse,
  LoginRequest,
  RefreshRequest,
  RegisterRequest,
  UserProfileResponse,
} from './types';

export function registerUser(payload: RegisterRequest): Promise<UserProfileResponse> {
  return apiRequest<UserProfileResponse>('/v1/auth/register', {
    method: 'POST',
    body: payload,
    skipAuth: true,
  });
}

export function loginUser(payload: LoginRequest): Promise<AuthResponse> {
  return apiRequest<AuthResponse>('/v1/auth/login', {
    method: 'POST',
    body: payload,
    skipAuth: true,
  });
}

export function refreshSession(payload: RefreshRequest): Promise<AuthResponse> {
  return apiRequest<AuthResponse>('/v1/auth/refresh', {
    method: 'POST',
    body: payload,
    skipAuth: true,
  });
}

export function logoutUser(payload: RefreshRequest): Promise<void> {
  return apiRequest<void>('/v1/auth/logout', {
    method: 'POST',
    body: payload,
  });
}

export function fetchCurrentUser(): Promise<UserProfileResponse> {
  return apiRequest<UserProfileResponse>('/v1/auth/me');
}

