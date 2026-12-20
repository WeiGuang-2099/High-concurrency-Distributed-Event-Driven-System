import { Suspense, useState } from 'react';
import { App as AntApp, ConfigProvider, Layout, Menu, Typography } from 'antd';
import {
  DashboardOutlined,
  CrownOutlined,
  TagOutlined,
} from '@ant-design/icons';
import { Link, Outlet, useNavigate, useLocation } from 'react-router-dom';

const { Header, Sider, Content } = Layout;
const { Title } = Typography;

const menuItems = [
  { key: '/admin', icon: <DashboardOutlined />, label: 'Dashboard' },
  { key: '/admin/auctions/create', icon: <CrownOutlined />, label: 'Create Auction' },
  { key: '/admin/tickets/create', icon: <TagOutlined />, label: 'Create Tickets' },
];

/**
 * The admin pages are plain Ant Design; this theme only brings their colours and type in
 * line with the bidder pages (see styles/base.css for the same values as CSS variables).
 */
const adminTheme = {
  token: {
    colorPrimary: '#4b1d52',
    colorLink: '#4b1d52',
    borderRadius: 6,
    fontFamily: "'Segoe UI', system-ui, -apple-system, 'Helvetica Neue', Arial, sans-serif",
  },
  components: {
    Layout: { siderBg: '#3a1540', triggerBg: '#2b0f30', headerBg: '#ffffff', bodyBg: '#f6f3f7' },
    Menu: { darkItemBg: '#3a1540', darkItemSelectedBg: '#6a2e73' },
  },
};

/**
 * Admin layout with sidebar navigation.
 */
export default function AdminLayout() {
  const navigate = useNavigate();
  const location = useLocation();
  const [collapsed, setCollapsed] = useState(false);

  return (
    <ConfigProvider theme={adminTheme}>
      <AntApp>
        <Layout style={{ minHeight: '100vh' }}>
          <Sider collapsible collapsed={collapsed} onCollapse={setCollapsed}>
            <div
              style={{
                height: 48,
                margin: 12,
                color: '#fff',
                textAlign: 'center',
                fontSize: 18,
                fontWeight: 700,
                lineHeight: '48px',
              }}
            >
              {collapsed ? 'A' : 'Admin Panel'}
            </div>
            <Menu
              theme="dark"
              mode="inline"
              selectedKeys={[location.pathname]}
              items={menuItems}
              onClick={({ key }) => navigate(key)}
            />
          </Sider>
          <Layout>
            <Header
              style={{
                display: 'flex',
                alignItems: 'center',
                justifyContent: 'space-between',
                padding: '0 24px',
              }}
            >
              <Title level={3} style={{ margin: '16px 0' }}>
                Auction Administration
              </Title>
              <Link to="/" className="textlink">
                Back to the lots
              </Link>
            </Header>
            <Content style={{ margin: 24 }}>
              <Suspense fallback={null}>
                <Outlet />
              </Suspense>
            </Content>
          </Layout>
        </Layout>
      </AntApp>
    </ConfigProvider>
  );
}
