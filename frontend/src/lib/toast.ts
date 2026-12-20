import { create } from 'zustand';

export type ToastKind = 'info' | 'success' | 'error';

export interface Toast {
  id: number;
  kind: ToastKind;
  text: string;
  title?: string;
}

interface ToastState {
  toasts: Toast[];
  dismiss: (id: number) => void;
}

/** How long a toast stays up. Errors stay longer: they usually ask for something. */
const LIFETIME_MS: Record<ToastKind, number> = { info: 5000, success: 5000, error: 8000 };

/** More than this many at once is noise; the oldest goes first. */
const MAX_VISIBLE = 4;

let nextId = 1;

export const useToasts = create<ToastState>((set) => ({
  toasts: [],
  dismiss: (id) => set((state) => ({ toasts: state.toasts.filter((t) => t.id !== id) })),
}));

function show(kind: ToastKind, text: string, title?: string): void {
  const id = nextId++;
  useToasts.setState((state) => ({
    toasts: [...state.toasts, { id, kind, text, title }].slice(-MAX_VISIBLE),
  }));
  window.setTimeout(() => useToasts.getState().dismiss(id), LIFETIME_MS[kind]);
}

/**
 * Short messages shown in the corner of the page (components/layout/Toaster.tsx). Callable
 * from anywhere, including the axios interceptors, which run outside React.
 */
export const toast = {
  info: (text: string, title?: string) => show('info', text, title),
  success: (text: string, title?: string) => show('success', text, title),
  error: (text: string, title?: string) => show('error', text, title),
};
