import React, {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
} from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { useLocation, useNavigate } from 'react-router-dom';
import {
  fetchCurrentUser,
  loginUser,
  logoutUser,
  registerUser,
} from '../api/auth';
import {
  clearAuthTokens,
  getStoredRefreshToken,
  refreshAccessTokenSingleFlight,
  registerSessionExpiredHandler,
  setAuthTokens,
} from '../api/client';
import type {
  LoginRequest,
  RegisterRequest,
  UserProfileResponse,
} from '../api/types';

export const AUTH_BROADCAST_CHANNEL = 'runweave-auth';

type AuthBroadcastEvent = {
  type: 'LOGOUT' | 'SESSION_INVALIDATED';
};

interface AuthContextValue {
  user: UserProfileResponse | null;
  isInitializing: boolean;
  isAuthenticated: boolean;
  login: (payload: LoginRequest) => Promise<UserProfileResponse>;
  register: (payload: RegisterRequest) => Promise<UserProfileResponse>;
  logout: () => Promise<void>;
}

const AuthContext = createContext<AuthContextValue | null>(null);

export function AuthProvider({ children }: { children: React.ReactNode }) {
  const [user, setUser] = useState<UserProfileResponse | null>(null);
  const [isInitializing, setIsInitializing] = useState<boolean>(true);
  const queryClient = useQueryClient();
  const navigate = useNavigate();
  const navigateRef = useRef(navigate);
  navigateRef.current = navigate;
  const location = useLocation();
  const locationRef = useRef(location);
  locationRef.current = location;

  const channelRef = useRef<BroadcastChannel | null>(null);

  const clearLocalSession = useCallback(() => {
    void queryClient.cancelQueries();
    clearAuthTokens();
    setUser(null);
    queryClient.clear();
  }, [queryClient]);

  const broadcastEvent = useCallback((type: AuthBroadcastEvent['type']) => {
    try {
      channelRef.current?.postMessage({ type } satisfies AuthBroadcastEvent);
    } catch {
      // Ignore BroadcastChannel errors
    }
  }, []);

  // Register session-expired callback with API client (avoids circular dependency on queryClient)
  useEffect(() => {
    registerSessionExpiredHandler(() => {
      clearLocalSession();
      broadcastEvent('SESSION_INVALIDATED');
      const current = locationRef.current;
      if (current.pathname !== '/login' && current.pathname !== '/register' && current.pathname !== '/welcome') {
        navigateRef.current('/login', { replace: true, state: { from: current } });
      }
    });
    return () => {
      registerSessionExpiredHandler(null);
    };
  }, [clearLocalSession, broadcastEvent]);

  // Cross-tab session invalidation via BroadcastChannel (no tokens transmitted)
  useEffect(() => {
    if (typeof BroadcastChannel === 'undefined') {
      return;
    }
    const channel = new BroadcastChannel(AUTH_BROADCAST_CHANNEL);
    channelRef.current = channel;

    const handleMessage = (event: MessageEvent<AuthBroadcastEvent>) => {
      const eventType = event.data?.type;
      if (eventType === 'LOGOUT' || eventType === 'SESSION_INVALIDATED') {
        clearLocalSession();
        navigateRef.current('/login', { replace: true });
      }
    };

    channel.addEventListener('message', handleMessage);
    return () => {
      channel.removeEventListener('message', handleMessage);
      channel.close();
      channelRef.current = null;
    };
  }, [clearLocalSession]);

  // Bootstrap gate on initial load
  useEffect(() => {
    let active = true;

    async function bootstrap() {
      const existingRefresh = getStoredRefreshToken();
      if (!existingRefresh) {
        if (active) {
          setUser(null);
          setIsInitializing(false);
        }
        return;
      }

      const accessToken = await refreshAccessTokenSingleFlight();
      if (!accessToken) {
        if (active) {
          clearLocalSession();
          setIsInitializing(false);
        }
        return;
      }

      try {
        const profile = await fetchCurrentUser();
        if (active) {
          setUser(profile);
        }
      } catch {
        if (active) {
          clearLocalSession();
        }
      } finally {
        if (active) {
          setIsInitializing(false);
        }
      }
    }

    void bootstrap();
    return () => {
      active = false;
    };
  }, [clearLocalSession]);

  const login = useCallback(async (payload: LoginRequest): Promise<UserProfileResponse> => {
    const auth = await loginUser(payload);
    queryClient.clear();
    setAuthTokens(auth.accessToken, auth.refreshToken);
    setUser(auth.user);
    return auth.user;
  }, [queryClient]);

  const register = useCallback(async (payload: RegisterRequest): Promise<UserProfileResponse> => {
    return registerUser(payload);
  }, []);

  const logout = useCallback(async () => {
    const refreshToken = getStoredRefreshToken();
    clearLocalSession();
    broadcastEvent('LOGOUT');
    try {
      if (refreshToken) {
        await logoutUser({ refreshToken });
      }
    } catch {
      // Clear local session regardless of backend network outcome
    } finally {
      navigate('/login', { replace: true });
    }
  }, [clearLocalSession, broadcastEvent, navigate]);

  const value = useMemo<AuthContextValue>(
    () => ({
      user,
      isInitializing,
      isAuthenticated: Boolean(user),
      login,
      register,
      logout,
    }),
    [user, isInitializing, login, register, logout],
  );

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth(): AuthContextValue {
  const ctx = useContext(AuthContext);
  if (!ctx) {
    throw new Error('useAuth must be used within an AuthProvider');
  }
  return ctx;
}

