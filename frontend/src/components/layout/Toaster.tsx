import { useToasts } from '@/lib/toast';

/**
 * Renders the messages queued with lib/toast. A polite live region, so a screen reader
 * announces each one without taking focus away from the bid controls.
 */
export function Toaster() {
  const toasts = useToasts((s) => s.toasts);
  const dismiss = useToasts((s) => s.dismiss);

  return (
    <div className="toasts" role="status" aria-live="polite">
      {toasts.map((t) => (
        <div key={t.id} className={`toast toast--${t.kind}`}>
          {t.title && <p className="toast__title">{t.title}</p>}
          <p className="toast__text">{t.text}</p>
          <button type="button" className="toast__close" onClick={() => dismiss(t.id)}>
            Dismiss
          </button>
        </div>
      ))}
    </div>
  );
}

export default Toaster;
