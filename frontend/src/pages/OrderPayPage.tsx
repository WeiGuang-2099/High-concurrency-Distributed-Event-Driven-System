import { Link, useParams } from 'react-router-dom';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { getOrder, payOrder } from '@/api/order';
import { formatMoney } from '@/lib/money';
import { ORDER_STATUS, orderSubject } from '@/lib/order';
import { formatWhen } from '@/lib/time';
import { toast } from '@/lib/toast';

/**
 * An order and its payment. The payment provider is a mock: no card is asked for, and it
 * declines some attempts so that the declined path can be seen.
 * REST: GET /api/orders/{id}, POST /api/orders/{id}/pay
 */
export default function OrderPayPage() {
  const { id } = useParams<{ id: string }>();
  const queryClient = useQueryClient();

  const {
    data: order,
    isLoading,
    // There is nothing to show. An order that only could not be read again stays on screen.
    isLoadingError,
  } = useQuery({
    queryKey: ['order', id],
    queryFn: () => getOrder(id!),
    enabled: !!id,
  });

  const payMutation = useMutation({
    mutationFn: () => payOrder(id!),
    onSuccess: (result) => {
      // A 200 only means the request was handled. The mock provider declines some payments
      // and hands the order back as CREATED, to be paid again.
      if (result.paymentStatus === 'SUCCESS') {
        toast.success('Payment received.');
      } else if (result.paymentStatus === 'FAILED') {
        toast.error('Nothing was charged. You can pay again.', 'The payment was declined');
      } else {
        toast.info(result.message);
      }
      queryClient.invalidateQueries({ queryKey: ['order', id] });
      queryClient.invalidateQueries({ queryKey: ['orders'] });
      queryClient.invalidateQueries({ queryKey: ['notifications'] });
    },
  });

  if (isLoadingError) {
    return (
      <div className="page">
        <div className="notice notice--alert">
          <p className="notice__title">Order {id} could not be shown</p>
          <p>It does not exist, or it belongs to another account.</p>
          <div className="actions">
            <Link className="btn" to="/profile">
              See my orders
            </Link>
          </div>
        </div>
      </div>
    );
  }

  if (isLoading || !order) {
    return (
      <div className="page">
        <p className="waiting" aria-busy="true">
          Fetching order {id}
        </p>
      </div>
    );
  }

  const paid = order.status === 'PAID' || order.status === 'COMPLETED';
  const closed = order.status === 'CANCELLED' || order.status === 'EXPIRED';
  const paying = payMutation.isPending || order.status === 'PAYING';

  return (
    <div className="page">
      <header className="page__head">
        <h1 className="h1 num">Order {order.id}</h1>
      </header>

      {/* Announced when the order changes state, which the page does not otherwise signal. */}
      <div aria-live="polite">
        {paid && (
          <>
            <h2 className="h2 outcome__title--paid">Paid</h2>
            <p className="lede">
              {order.paidAt ? `Payment received, ${formatWhen(order.paidAt)}. ` : ''}
              Nothing more to do for this order.
            </p>
          </>
        )}
        {closed && (
          <>
            <h2 className="h2 outcome__title--closed">
              {order.status === 'CANCELLED' ? 'Cancelled' : 'Expired'}
            </h2>
            <p className="lede">
              {order.status === 'CANCELLED'
                ? 'This order was cancelled and can no longer be paid.'
                : 'This order was not paid in time and can no longer be paid.'}
            </p>
          </>
        )}
      </div>

      <dl className="statement num">
        <div className="statement__row">
          <dt>For</dt>
          <dd>
            {order.type === 'AUCTION' ? (
              <Link className="textlink" to={`/auctions/${order.referenceId}`}>
                {orderSubject(order)}
              </Link>
            ) : (
              orderSubject(order)
            )}
          </dd>
        </div>
        <div className="statement__row">
          <dt>Placed</dt>
          <dd>{formatWhen(order.createdAt)}</dd>
        </div>
        <div className="statement__row">
          <dt>Status</dt>
          <dd>
            <span className={ORDER_STATUS[order.status].chip}>{ORDER_STATUS[order.status].label}</span>
          </dd>
        </div>
        <div className="statement__row statement__row--total">
          <dt>Total</dt>
          <dd>{formatMoney(order.amount)}</dd>
        </div>
      </dl>

      {!paid && !closed && (
        <div className="pay">
          <button
            type="button"
            className="btn btn--big num"
            disabled={paying}
            onClick={() => payMutation.mutate()}
          >
            {paying ? 'Paying' : `Pay ${formatMoney(order.amount)}`}
          </button>
          <p className="pay__note">
            This is a test payment: no card is needed. The provider declines some attempts on
            purpose, and a declined order can simply be paid again.
          </p>
        </div>
      )}

      <div className="actions">
        <Link className="textlink" to="/profile">
          {paid || closed ? 'See my orders' : 'Pay later, from My orders'}
        </Link>
        <Link className="textlink" to="/">
          Back to the lots
        </Link>
      </div>
    </div>
  );
}
