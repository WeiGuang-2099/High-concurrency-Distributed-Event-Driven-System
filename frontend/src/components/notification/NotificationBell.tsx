import { useEffect, useRef, useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { listNotifications, markAsRead } from '@/api/notification';
import { formatWhen } from '@/lib/time';

/**
 * The signed-in user's notifications: a button with the unread count that opens the ten most
 * recent. Pages that learn of something new over the socket (an outbid, a hammer) invalidate
 * the ['notifications'] query, so the count moves without waiting for the half-minute poll.
 *
 * The service has no unread total, only the list. When all ten on the page are unread and
 * there are older ones behind them, the count is written "10+" rather than as an exact number.
 */
export function NotificationBell() {
  const [open, setOpen] = useState(false);
  const rootRef = useRef<HTMLDivElement>(null);
  const queryClient = useQueryClient();

  const { data: notificationsPage } = useQuery({
    queryKey: ['notifications', 'recent'],
    queryFn: () => listNotifications(0, 10),
    refetchInterval: 30_000,
  });

  const notifications = notificationsPage?.content ?? [];
  const unread = notifications.filter((n) => !n.read);
  const olderExist = (notificationsPage?.totalElements ?? 0) > notifications.length;
  const unreadText =
    unread.length === notifications.length && olderExist
      ? `${unread.length}+`
      : String(unread.length);

  const markReadMutation = useMutation({
    mutationFn: (id: string) => markAsRead(id),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['notifications'] });
    },
  });

  // Close on a click elsewhere or on Escape, as any menu does.
  useEffect(() => {
    if (!open) return;
    const onPointerDown = (e: MouseEvent) => {
      if (!rootRef.current?.contains(e.target as Node)) setOpen(false);
    };
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') setOpen(false);
    };
    document.addEventListener('mousedown', onPointerDown);
    document.addEventListener('keydown', onKeyDown);
    return () => {
      document.removeEventListener('mousedown', onPointerDown);
      document.removeEventListener('keydown', onKeyDown);
    };
  }, [open]);

  return (
    <div className="bell" ref={rootRef}>
      <button
        type="button"
        className="bell__button"
        aria-expanded={open}
        aria-controls="notification-panel"
        onClick={() => setOpen((o) => !o)}
      >
        Notifications
        {unread.length > 0 && (
          <span className="bell__count num">
            {unreadText}
            <span className="sr-only"> unread</span>
          </span>
        )}
      </button>

      {open && (
        <div id="notification-panel" className="bell__panel">
          <div className="bell__head">
            <strong>Notifications</strong>
            {unread.length > 0 && (
              <button
                type="button"
                className="bell__markall"
                onClick={() => unread.forEach((n) => markReadMutation.mutate(n.id))}
              >
                Mark all as read
              </button>
            )}
          </div>

          {notifications.length === 0 ? (
            <p className="bell__empty">
              Nothing yet. You are told here when you are outbid, win a lot or a payment goes
              through.
            </p>
          ) : (
            notifications.map((n) => (
              <button
                key={n.id}
                type="button"
                className={n.read ? 'bell__item' : 'bell__item bell__item--unread'}
                onClick={() => {
                  if (!n.read) markReadMutation.mutate(n.id);
                }}
              >
                <span className="bell__title">{n.title}</span>
                {!n.read && <span className="sr-only"> (unread)</span>}
                <br />
                <span>{n.content}</span>
                <br />
                <span className="muted small num">{formatWhen(n.createdAt)}</span>
              </button>
            ))
          )}
        </div>
      )}
    </div>
  );
}

export default NotificationBell;
