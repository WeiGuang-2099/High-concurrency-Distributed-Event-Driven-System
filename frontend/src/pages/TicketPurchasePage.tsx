import { useCallback } from 'react';
import { Link, useNavigate, useParams } from 'react-router-dom';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { getStockByEvent, reserve } from '@/api/ticket';
import { createOrder } from '@/api/order';
import TicketRow from '@/components/ticket/TicketRow';
import { useStompSubscription } from '@/hooks/useStompSubscription';
import { ticketTotal } from '@/lib/money';
import { toast } from '@/lib/toast';
import type { TicketStock, TicketStockMessage } from '@/types';

/**
 * Tickets on general sale for one event, with stock counts that follow the socket.
 *
 * REST:
 *   GET  /api/tickets/events/{eventId}
 *   POST /api/tickets/reserve
 *   POST /api/orders
 *
 * WebSocket subscriptions:
 *   /topic/ticket/{eventId}/reserved  -> stock decreased
 *   /topic/ticket/{eventId}/released  -> stock restored
 */
export default function TicketPurchasePage() {
  const { eventId } = useParams<{ eventId: string }>();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const {
    data: stocks,
    isLoading,
    // There is nothing to show. Counts that only could not be read again stay on screen.
    isLoadingError,
    refetch,
  } = useQuery({
    queryKey: ['tickets', eventId],
    queryFn: () => getStockByEvent(eventId!),
    enabled: !!eventId,
  });

  // Reserve -> create order -> payment page. Both calls are one mutation, so the Buy button
  // stays busy until the order exists and a failure of either one ends up in the same place.
  const purchaseMutation = useMutation({
    mutationFn: async (params: { stock: TicketStock; quantity: number }) => {
      const reservation = await reserve({
        eventId: params.stock.eventId,
        ticketType: params.stock.ticketType,
        quantity: params.quantity,
      });
      // The order service takes the amount from the request (it does not price the
      // reservation itself yet), so it has to be the listed price times the quantity.
      return createOrder({
        reservationId: reservation.reservationId,
        amount: ticketTotal(params.stock.price, params.quantity),
      });
    },
    onSuccess: (order) => {
      toast.success('Your tickets are held. Pay for them to keep them.');
      navigate(`/orders/${order.id}/pay`);
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: ['tickets', eventId] });
      // A reservation is announced with a notification; let the bell show it now.
      queryClient.invalidateQueries({ queryKey: ['notifications'] });
    },
  });

  const refreshStock = useCallback(() => {
    queryClient.invalidateQueries({ queryKey: ['tickets', eventId] });
  }, [eventId, queryClient]);

  // The id comes from the address. The server refuses a topic that is a pattern, such as one
  // with a "*", and ends the connection.
  const topic = /^\d+$/.test(eventId ?? '') ? `/topic/ticket/${eventId}` : null;
  useStompSubscription<TicketStockMessage>(topic && `${topic}/reserved`, refreshStock);
  useStompSubscription<TicketStockMessage>(topic && `${topic}/released`, refreshStock);

  if (isLoading) {
    return (
      <div className="page">
        <p className="waiting" aria-busy="true">
          Fetching the tickets for event {eventId}
        </p>
      </div>
    );
  }

  if (isLoadingError) {
    return (
      <div className="page">
        <div className="notice notice--alert">
          <p className="notice__title">The tickets could not be loaded</p>
          <p>The ticket service did not answer. It may still be starting.</p>
          <div className="actions">
            <button type="button" className="btn" onClick={() => refetch()}>
              Try again
            </button>
          </div>
        </div>
      </div>
    );
  }

  if (!stocks || stocks.length === 0) {
    return (
      <div className="page">
        <div className="notice">
          <p className="notice__title">Event {eventId} has no tickets on sale</p>
          <p>Check the event number in the address, or go back to the lots.</p>
          <div className="actions">
            <Link className="btn" to="/">
              See the open lots
            </Link>
          </div>
        </div>
      </div>
    );
  }

  return (
    <div className="page">
      <header className="page__head">
        <h1 className="h1">Tickets for event {eventId}</h1>
        <p className="lede">
          Buying holds your tickets and takes you to payment. The counts below move as other
          people buy.
        </p>
      </header>

      <ul className="tickets">
        {stocks.map((stock) => (
          <TicketRow
            key={stock.stockId}
            stock={stock}
            onBuy={(quantity) => purchaseMutation.mutate({ stock, quantity })}
            busy={purchaseMutation.isPending}
          />
        ))}
      </ul>
    </div>
  );
}
