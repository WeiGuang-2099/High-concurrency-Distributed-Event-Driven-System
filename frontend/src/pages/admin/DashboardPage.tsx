import { Card, Col, Row, Statistic, Typography, Skeleton } from 'antd';
import { CrownOutlined, ThunderboltOutlined } from '@ant-design/icons';
import { useQuery } from '@tanstack/react-query';
import { MAX_AUCTION_PAGE, listAuctions } from '@/api/auction';

const { Title } = Typography;

/**
 * Admin dashboard: what can be told from the list of lots the home page reads (the newest
 * hundred).
 *
 * There is no aggregation endpoint and no way for an admin to list other people's orders
 * (GET /api/orders returns the caller's own), so there are no order or revenue figures here:
 * the two that used to be shown were the admin's own orders under a platform-wide label.
 */
export default function DashboardPage() {
  const { data: page, isLoading: auctionsLoading } = useQuery({
    queryKey: ['auctions', 'list'],
    queryFn: () => listAuctions(0, MAX_AUCTION_PAGE),
  });

  const open = (page?.items ?? []).filter((a) => a.status === 'ACTIVE');
  const activeAuctions = open.length;
  const auctionsWithBids = open.filter((a) => a.currentHighestBid != null).length;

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
              valueStyle={{ color: '#4b1d52' }}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} md={6}>
          <Card>
            <Statistic
              title="Open Auctions With Bids"
              value={auctionsWithBids}
              prefix={<ThunderboltOutlined />}
              valueStyle={{ color: '#4b1d52' }}
            />
          </Card>
        </Col>
      </Row>
    </div>
  );
}