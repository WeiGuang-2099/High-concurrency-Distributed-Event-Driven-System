import { useParams, useNavigate } from 'react-router-dom';
import { Card, Typography, Button, Descriptions, Result, Spin, Space } from 'antd';
import { CheckCircleOutlined, CloseCircleOutlined } from '@ant-design/icons';
import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query';
import { getOrder, payOrder } from '@/api/order';
import { message } from 'antd';
import type { OrderStatus } from '@/types';

const { Title } = Typography;

const STATUS_COLOR: Record<OrderStatus, string> = {
  CREATED: 'orange',
  PAYING: 'blue',
  PAID: 'green',
  COMPLETED: 'green',
  CANCELLED: 'red',
  EXPIRED: 'red',
};

/**
 * Order payment page with mock payment.
 * REST: GET /api/orders/{id}, POST /api/orders/{id}/pay
 */
export default function OrderPayPage() {
  const { id } = useParams<{ id: string }>();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const { data: order, isLoading } = useQuery({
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
        message.success('Payment successful!');
      } else if (result.paymentStatus === 'FAILED') {
        message.error('The payment was declined. Nothing was charged, please try again.');
      } else {
        message.info(result.message);
      }
      queryClient.invalidateQueries({ queryKey: ['order', id] });
      queryClient.invalidateQueries({ queryKey: ['orders'] });
    },
  });

  if (isLoading || !order) {
    return (
      <div style={{ padding: 24, textAlign: 'center' }}>
        <Spin size="large" />
      </div>
    );
  }

  // Payment success state. A paid order passes through PAID and rests at COMPLETED.
  if (order.status === 'PAID' || order.status === 'COMPLETED') {
    return (
      <div style={{ padding: 24 }}>
        <Result
          icon={<CheckCircleOutlined style={{ color: '#52c41a' }} />}
          status="success"
          title="Payment Successful!"
          subTitle={`Order #${order.id} has been confirmed.`}
          extra={[
            <Button type="primary" key="profile" onClick={() => navigate('/profile')}>
              View My Orders
            </Button>,
            <Button key="home" onClick={() => navigate('/')}>
              Back to Home
            </Button>,
          ]}
        />
      </div>
    );
  }

  // Closed without payment. Such an order cannot be paid any more, so there is no retry.
  if (order.status === 'CANCELLED' || order.status === 'EXPIRED') {
    return (
      <div style={{ padding: 24 }}>
        <Result
          icon={<CloseCircleOutlined style={{ color: '#ff4d4f' }} />}
          status="error"
          title={order.status === 'CANCELLED' ? 'Order Cancelled' : 'Order Expired'}
          subTitle={
            order.status === 'CANCELLED'
              ? `Order #${order.id} was cancelled.`
              : `Order #${order.id} was not paid in time.`
          }
          extra={[
            <Button type="primary" key="home" onClick={() => navigate('/')}>
              Back to Home
            </Button>,
          ]}
        />
      </div>
    );
  }

  // Default: payment form.
  return (
    <div style={{ padding: 24, maxWidth: 600, margin: '0 auto' }}>
      <Title level={2}>Order Summary</Title>
      <Card>
        <Descriptions column={1} bordered>
          <Descriptions.Item label="Order ID">{order.id}</Descriptions.Item>
          <Descriptions.Item label="Type">{order.type}</Descriptions.Item>
          <Descriptions.Item label="Reference ID">{order.referenceId}</Descriptions.Item>
          <Descriptions.Item label="Amount">
            <Typography.Text strong style={{ fontSize: 20, color: '#cf1322' }}>
              ${order.amount.toFixed(2)}
            </Typography.Text>
          </Descriptions.Item>
          <Descriptions.Item label="Status">
            <Typography.Text style={{ color: STATUS_COLOR[order.status] }}>
              {order.status}
            </Typography.Text>
          </Descriptions.Item>
          <Descriptions.Item label="Created At">
            {new Date(order.createdAt).toLocaleString()}
          </Descriptions.Item>
        </Descriptions>

        <div style={{ marginTop: 24, textAlign: 'center' }}>
          <Space>
            <Button
              type="primary"
              size="large"
              loading={payMutation.isPending || order.status === 'PAYING'}
              onClick={() => payMutation.mutate()}
            >
              Pay Now (${order.amount.toFixed(2)})
            </Button>
            <Button size="large" onClick={() => navigate('/profile')}>
              Cancel
            </Button>
          </Space>
        </div>
      </Card>
    </div>
  );
}