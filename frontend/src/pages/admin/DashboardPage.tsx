import { Card, Col, Row, Statistic, Typography, Skeleton } from 'antd';
import { CrownOutlined, ThunderboltOutlined } from '@ant-design/icons';
import { useQuery } from '@tanstack/react-query';
import { getHotAuctions } from '@/api/auction';
import type { Auction } from '@/types';

const { Title } = Typography;

/**
 * Admin dashboard: what can be told from the open auctions on the home page list.
 *
 * There is no aggregation endpoint and no way for an admin to list other people's orders
 * (GET /api/orders returns the caller's own), so there are no order or revenue figures here:
 * the two that used to be shown were the admin's own orders under a platform-wide label.
 */
export default function DashboardPage() {
  const { data: auctions, isLoading: auctionsLoading } = useQuery({
    queryKey: ['auctions', 'hot'],
    queryFn: getHotAuctions,
  });

  const activeAuctions = (auctions ?? []).filter((a: Auction) => a.status === 'ACTIVE').length;
  const auctionsWithBids = (auctions ?? []).filter((a: Auction) => a.currentHighestBid).length;

  if (auctionsLoading) {
    return <Skeleton active paragraph={{ rows: 4 }} />;
  }

  return (
    <div>
      <Title level={3}>Dashboard</Title>
      <Row gutter={16}>
        <Col xs={24} sm={12} md={6}>
          <Card>
            <Statistic
              title="Active Auctions"
              value={activeAuctions}
              prefix={<CrownOutlined />}
              valueStyle={{ color: '#1890ff' }}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} md={6}>
          <Card>
            <Statistic
              title="Open Auctions With Bids"
              value={auctionsWithBids}
              prefix={<ThunderboltOutlined />}
              valueStyle={{ color: '#cf1322' }}
            />
          </Card>
        </Col>
      </Row>
    </div>
  );
}