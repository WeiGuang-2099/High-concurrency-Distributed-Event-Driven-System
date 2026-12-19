import { useCallback } from 'react';
import { useParams, useNavigate } from 'react-router-dom';
import { Row, Col, Typography, Skeleton, Empty, message } from 'antd';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { getStockByEvent, reserve } from '@/api/ticket';
import { createOrder } from '@/api/order';
import TicketCard from '@/components/ticket/TicketCard';
import { useStompSubscription } from '@/hooks/useStompSubscription';
import { ticketTotal } from '@/lib/money';
import type { StockReservedEvent, StockReleasedEvent, TicketStock } from '@/types';

const { Title } = Typography;

/**
 * Ticket purchase page with real-time stock updates via WebSocket.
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

  const { data: stocks, isLoading } = useQuery({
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
      message.success('Tickets reserved. Redirecting to payment...');
      navigate(`/orders/${order.id}/pay`);
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: ['tickets', eventId] });
    },
  });

  // WS: stock reserved -> refresh stock counts.
  const handleStockReserved = useCallback(
    (_msg: StockReservedEvent) => {
      queryClient.invalidateQueries({ queryKey: ['tickets', eventId] });
    },
    [eventId, queryClient],
  );

  // WS: stock released -> refresh stock counts.
  const handleStockReleased = useCallback(
    (_msg: StockReleasedEvent) => {
      queryClient.invalidateQueries({ queryKey: ['tickets', eventId] });
    },
    [eventId, queryClient],
  );

  useStompSubscription<StockReservedEvent>(
    eventId ? `/topic/ticket/${eventId}/reserved` : null,
    handleStockReserved,
  );
  useStompSubscription<StockReleasedEvent>(
    eventId ? `/topic/ticket/${eventId}/released` : null,
    handleStockReleased,
  );

  if (isLoading) {
    return (
      <div style={{ padding: 24 }}>
        <Skeleton active paragraph={{ rows: 6 }} />
      </div>
    );
  }

  if (!stocks || stocks.length === 0) {
    return (
      <div style={{ padding: 24 }}>
        <Empty description="No tickets available for this event" />
      </div>
    );
  }

  return (
    <div style={{ padding: 24 }}>
      <Title level={2}>Buy Tickets - Event #{eventId}</Title>
      <Row gutter={[16, 16]}>
        {stocks.map((stock) => (
          <Col key={stock.stockId} xs={24} sm={12} md={8}>
            <TicketCard
              stock={stock}
              onBuy={(quantity) => purchaseMutation.mutate({ stock, quantity })}
              loading={purchaseMutation.isPending}
            />
          </Col>
        ))}
      </Row>
    </div>
  );
}