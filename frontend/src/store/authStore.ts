import { create } from 'zustand';
import { TOKEN_STORAGE_KEY } from '@/api/client';
import { decodeJwt, isJwtExpired } from '@/lib/jwt';
import type { User } from '@/types';

interface AuthState {
  token: string | null;
  user: User | null;
  isAdmin: boolean;
  isAuthenticated: boolean;

  /** Persist token to localStorage + derive flags. */
  setToken: (token: string) => void;

  /** Set the user profile (fetched from /api/users/me). */
  setUser: (user: User) => void;

  /** Clear all auth state (logout). */
  clear: () => void;

  /** Initialize from localStorage on app startup. */
  hydrate: () => void;
}

type Session = Pick<AuthState, 'token' | 'user' | 'isAdmin' | 'isAuthenticated'>;

const SIGNED_OUT: Session = { token: null, user: null, isAdmin: false, isAuthenticated: false };

/** The session a stored token stands for, or signed out if it is missing, malformed or expired. */
function sessionFromToken(token: string | null): Session {
  const payload = token ? decodeJwt(token) : null;
  if (!token || !payload || isJwtExpired(payload)) {
    return SIGNED_OUT;
  }
  return {
    token,
    isAuthenticated: true,
    isAdmin: (payload.roles || '').toUpperCase().includes('ADMIN'),
    // Lightweight user derived from JWT; enriched by /api/users/me after login.
    user: {
      id: Number(payload.sub),
      username: payload.username,
      email: '',
      role: payload.roles,
      createdAt: '',
    },
  };
}

export const useAuthStore = create<AuthState>((set) => ({
  // Read the stored token while the store is created, not in an effect after the first
  // render: RequireAuth runs during that first render, and with an empty store it sent a
  // signed-in user to /login on every reload or typed URL of a protected page.
  ...sessionFromToken(localStorage.getItem(TOKEN_STORAGE_KEY)),

  setToken: (token: string) => {
    localStorage.setItem(TOKEN_STORAGE_KEY, token);
    set(sessionFromToken(token));
  },

  setUser: (user: User) => {
    set((state) => ({
      user,
      isAdmin: (user.role || '').toUpperCase().includes('ADMIN') || state.isAdmin,
    }));
  },

  clear: () => {
    localStorage.removeItem(TOKEN_STORAGE_KEY);
    set(SIGNED_OUT);
  },

  hydrate: () => {
    const session = sessionFromToken(localStorage.getItem(TOKEN_STORAGE_KEY));
    if (!session.isAuthenticated) {
      localStorage.removeItem(TOKEN_STORAGE_KEY);
    }
    set(session);
  },
}));