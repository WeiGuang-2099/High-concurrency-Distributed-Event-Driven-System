import axios, { AxiosError, AxiosResponse, InternalAxiosRequestConfig } from 'axios';
import { IS_DEMO } from '@/lib/demo';
import { toast } from '@/lib/toast';
import type { ApiResponse, ErrorResponse } from '@/types';

/**
 * localStorage key for the JWT access token.
 * The value is set/cleared by the auth store (Zustand).
 */
export const TOKEN_STORAGE_KEY = 'auction_token';

/**
 * Path that should not trigger a 401 redirect (to avoid loops on the login page).
 */
const PUBLIC_PATHS = ['/api/users/login', '/api/users/register'];

const baseURL = import.meta.env.VITE_API_BASE_URL || '';

export const apiClient = axios.create({
  baseURL,
  timeout: 15000,
  headers: {
    'Content-Type': 'application/json',
  },
});

// Demo builds answer every request from src/demo instead of the network. The condition is a
// build-time constant, so a normal build drops this branch and the demo code with it.
if (IS_DEMO) {
  apiClient.defaults.adapter = async (config) => {
    const { demoAdapter } = await import('@/demo/adapter');
    return demoAdapter(config);
  };
}

/* -------------------------------------------------------------------------- */
/* Request interceptor: attach JWT                                           */
/* -------------------------------------------------------------------------- */
apiClient.interceptors.request.use(
  (config: InternalAxiosRequestConfig) => {
    const token = localStorage.getItem(TOKEN_STORAGE_KEY);
    if (token && config.headers) {
      config.headers.Authorization = `Bearer ${token}`;
    }
    return config;
  },
  (error: unknown) => Promise.reject(error),
);

/* -------------------------------------------------------------------------- */
/* Response interceptor: unwrap ApiResponse + centralized error handling     */
/* -------------------------------------------------------------------------- */
/** Set once a refused token has started the trip to the sign-in page. */
let leavingForSignIn = false;

apiClient.interceptors.response.use(
  (response: AxiosResponse<ApiResponse<unknown>>) => {
    const body = response.data;

    // Successful business response: unwrap `data` field.
    if (body && typeof body.code === 'number' && body.code >= 200 && body.code < 300) {
      // Return the unwrapped payload so callers can use it directly.
      // We patch `data` to be the inner data, keeping axios response shape.
      response.data = body.data as never;
      return response;
    }

    // Business-level error returned with HTTP 200 but non-success code.
    const errorMsg = body?.message || 'Request failed';
    toast.error(errorMsg);
    return Promise.reject(new Error(errorMsg));
  },
  (error: AxiosError<ErrorResponse>) => {
    const status = error.response?.status;
    const requestUrl = error.config?.url || '';
    const isPublicPath = PUBLIC_PATHS.some((p) => requestUrl.includes(p));

    // 401: the token has expired or been refused. Drop it and go to the sign-in page, which
    // says why (the page is reloaded, so a toast raised here would never be seen).
    if (status === 401 && !isPublicPath) {
      localStorage.removeItem(TOKEN_STORAGE_KEY);
      // The app may be served under a sub-path (Vite's base); routes are relative to it.
      const base = import.meta.env.BASE_URL;
      const fullPath = window.location.pathname;
      const route = fullPath.startsWith(base) ? `/${fullPath.slice(base.length)}` : fullPath;
      const onSignInPage = route.startsWith('/login') || route.startsWith('/register');
      // A page makes several calls at once and each of them is refused; only the first
      // sends the tab on its way.
      if (!leavingForSignIn && !onSignInPage) {
        leavingForSignIn = true;
        const query = new URLSearchParams({ redirect: route, ended: '1' });
        window.location.href = `${base}login?${query.toString()}`;
      }
      return Promise.reject(error);
    }

    // Extract error message from known shapes.
    let errorMsg = 'Network error, please try again';
    if (error.response?.data) {
      errorMsg = error.response.data.message || errorMsg;
    } else if (error.message) {
      errorMsg = error.message;
    }

    // The sign-in and registration forms show their own errors, next to the fields.
    if (!isPublicPath) {
      toast.error(errorMsg);
    }
    return Promise.reject(error);
  },
);

/**
 * The message to show for a failed call: what the server said when it answered, otherwise the
 * fallback. Not the axios default ("Request failed with status code 401").
 */
export function apiErrorMessage(error: unknown, fallback: string): string {
  if (axios.isAxiosError<ErrorResponse>(error)) {
    return error.response?.data?.message || fallback;
  }
  return error instanceof Error && error.message ? error.message : fallback;
}

/**
 * Typed helper for GET requests that returns the unwrapped data directly.
 */
export async function get<T>(url: string, params?: Record<string, unknown>): Promise<T> {
  const res = await apiClient.get<T>(url, { params });
  return res.data;
}

/**
 * Typed helper for POST requests that returns the unwrapped data directly.
 */
export async function post<T>(url: string, body?: unknown): Promise<T> {
  const res = await apiClient.post<T>(url, body);
  return res.data;
}

/**
 * Typed helper for PUT requests that returns the unwrapped data directly.
 */
export async function put<T>(url: string, body?: unknown): Promise<T> {
  const res = await apiClient.put<T>(url, body);
  return res.data;
}

/**
 * Typed helper for DELETE requests that returns the unwrapped data directly.
 */
export async function del<T>(url: string): Promise<T> {
  const res = await apiClient.delete<T>(url);
  return res.data;
}