import { useState } from 'react';
import { Link } from 'react-router-dom';
import { useQuery } from '@tanstack/react-query';
import { listOrders } from '@/api/order';
import { formatMoney } from '@/lib/money';
import { ORDER_STATUS, orderSubject } from '@/lib/order';
import { formatWhen } from '@/lib/time';
import { useAuthStore } from '@/store/authStore';

const PAGE_SIZE = 10;

/**
 * The signed-in user's orders: tickets they bought and lots they won.
 *
 * There is no list of a user's bids here because the backend has no endpoint for one; a bid
 * that wins shows up as an order.
 * REST: GET /api/orders?page=&size= (the caller's own orders, pages from 1)
 */
export default function ProfilePage() {
  const user = useAuthStore((s) => s.user);
  const [page, setPage] = useState(1);

  const {
    data: ordersPage,
    isLoading,
    isError,
    refetch,
  } = useQuery({
    queryKey: ['orders', page],
    queryFn: () => listOrders(page, PAGE_SIZE),
  });

  const orders = ordersPage?.records ?? [];
  const pages = Math.max(1, ordersPage?.pages ?? 1);

  return (
    <div className="page">
      <header className="page__head">
        <h1 className="h1">My orders</h1>
        <p className="lede num">
          {user?.username}, paddle {user?.id}. Winning a lot or buying tickets creates an order,
          which is paid from here.
        </p>
      </header>

      {isLoading && (
        <p className="waiting" aria-busy="true">
          Fetching your orders
        </p>
      )}

      {isError && (
        <div className="notice notice--alert">
          <p className="notice__title">Your orders could not be loaded</p>
          <p>The order service did not answer. It may still be starting.</p>
          <div className="actions">
            <button type="button" className="btn" onClick={() => refetch()}>
              Try again
            </button>
          </div>
        </div>
      )}

      {ordersPage && orders.length === 0 && (
        <div className="notice">
          <p className="notice__title">You have no orders yet</p>
          <p>Bid on a lot and win it, and the order to pay appears here.</p>
          <div className="actions">
            <Link className="btn" to="/">
              See the open lots
            </Link>
          </div>
        </div>
      )}

      {orders.length > 0 && (
        <>
          <ul className="orders num">
            {orders.map((order) => (
              <li key={order.id} className="order">
                <span className="order__no">Order {order.id}</span>
                <span className="order__what">{orderSubject(order)}</span>
                <span className="order__chip">
                  <span className={ORDER_STATUS[order.status].chip}>
                    {ORDER_STATUS[order.status].label}
                  </span>
                </span>
                <span className="order__when muted">{formatWhen(order.createdAt)}</span>
                <span className="order__amt">{formatMoney(order.amount)}</span>
                <span className="order__go">
                  <Link className="textlink" to={`/orders/${order.id}/pay`}>
                    {order.status === 'CREATED' ? 'Pay' : 'View'}
                    <span className="sr-only"> order {order.id}</span>
                  </Link>
                </span>
              </li>
            ))}
          </ul>

          {pages > 1 && (
            <div className="pager num">
              <button
                type="button"
                className="btn btn--quiet"
                disabled={page <= 1}
                onClick={() => setPage(page - 1)}
              >
                Previous
              </button>
              <span>
                Page {page} of {pages}
              </span>
              <button
                type="button"
                className="btn btn--quiet"
                disabled={page >= pages}
                onClick={() => setPage(page + 1)}
              >
                Next
              </button>
            </div>
          )}
        </>
      )}
    </div>
  );
}
