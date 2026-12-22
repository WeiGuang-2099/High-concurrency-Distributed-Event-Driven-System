import { Suspense, lazy, useEffect } from 'react';
import { BrowserRouter, Routes, Route, Navigate } from 'react-router-dom';
import { QueryClientProvider } from '@tanstack/react-query';

import { useAuthStore } from '@/store/authStore';
import { queryClient } from '@/lib/queryClient';
import { connectWebSocket } from '@/lib/websocket';

import MainLayout from '@/components/layout/MainLayout';
import Toaster from '@/components/layout/Toaster';
import RequireAuth from '@/components/auth/RequireAuth';

import HomePage from '@/pages/HomePage';
import LoginPage from '@/pages/LoginPage';
import RegisterPage from '@/pages/RegisterPage';
import AuctionDetailPage from '@/pages/AuctionDetailPage';
import TicketPurchasePage from '@/pages/TicketPurchasePage';
import OrderPayPage from '@/pages/OrderPayPage';
import ProfilePage from '@/pages/ProfilePage';
import NotFoundPage from '@/pages/NotFoundPage';

// The admin pages are the only ones built on Ant Design. Loading them on demand keeps that
// library out of what a bidder downloads.
const AdminLayout = lazy(() => import('@/pages/admin/AdminLayout'));
const DashboardPage = lazy(() => import('@/pages/admin/DashboardPage'));
const CreateAuctionPage = lazy(() => import('@/pages/admin/CreateAuctionPage'));
const CreateTicketPage = lazy(() => import('@/pages/admin/CreateTicketPage'));

/**
 * Root application component.
 *
 * On mount: hydrate auth state from localStorage and connect WebSocket
 * if a valid token is present.
 */
function App() {
  const hydrate = useAuthStore((s) => s.hydrate);
  const isAuthenticated = useAuthStore((s) => s.isAuthenticated);

  useEffect(() => {
    hydrate();
  }, [hydrate]);

  // Connect WebSocket when authenticated (and disconnect handled on logout).
  useEffect(() => {
    if (isAuthenticated) {
      connectWebSocket().catch((e) => console.warn('Initial WS connect failed:', e));
    }
  }, [isAuthenticated]);

  return (
    <QueryClientProvider client={queryClient}>
      {/* Unless told not to, React Router 7 renders a navigation as a transition, and flushSync
          does not wait for one. Signing out needs the next page on screen at once: see
          handleSignOut in SiteHeader. */}
      <BrowserRouter basename={import.meta.env.BASE_URL} useTransitions={false}>
        <Routes>
          {/* Bidder pages, under the navigation bar */}
          <Route element={<MainLayout />}>
            <Route path="/login" element={<LoginPage />} />
            <Route path="/register" element={<RegisterPage />} />
            {/* The gateway serves only sign-in and registration without a token, so every
                page that shows data is a signed-in page. */}
            <Route
              path="/"
              element={
                <RequireAuth>
                  <HomePage />
                </RequireAuth>
              }
            />
            <Route
              path="/auctions/:id"
              element={
                <RequireAuth>
                  <AuctionDetailPage />
                </RequireAuth>
              }
            />
            <Route
              path="/tickets/:eventId"
              element={
                <RequireAuth>
                  <TicketPurchasePage />
                </RequireAuth>
              }
            />
            <Route
              path="/orders/:id/pay"
              element={
                <RequireAuth>
                  <OrderPayPage />
                </RequireAuth>
              }
            />
            <Route
              path="/profile"
              element={
                <RequireAuth>
                  <ProfilePage />
                </RequireAuth>
              }
            />
            <Route path="/404" element={<NotFoundPage />} />
          </Route>

          {/* Admin routes */}
          <Route
            path="/admin"
            element={
              <RequireAuth adminOnly>
                <Suspense fallback={<p className="page waiting">Opening the admin pages</p>}>
                  <AdminLayout />
                </Suspense>
              </RequireAuth>
            }
          >
            <Route index element={<DashboardPage />} />
            <Route path="auctions/create" element={<CreateAuctionPage />} />
            <Route path="tickets/create" element={<CreateTicketPage />} />
          </Route>

          {/* Fallback */}
          <Route path="*" element={<Navigate to="/404" replace />} />
        </Routes>
      </BrowserRouter>
      <Toaster />
    </QueryClientProvider>
  );
}

export default App;
