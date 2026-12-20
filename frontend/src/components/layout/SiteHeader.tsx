import { flushSync } from 'react-dom';
import { Link, NavLink, useNavigate } from 'react-router-dom';
import { useQueryClient } from '@tanstack/react-query';
import { useAuthStore } from '@/store/authStore';
import { logout as logoutApi } from '@/api/auth';
import { wsManager } from '@/lib/websocket';
import NotificationBell from '@/components/notification/NotificationBell';

/**
 * The bar across the top of every bidder page. A signed-in user is named with their paddle
 * number, which is their account id: it is how they appear to everyone else in the room.
 */
export function SiteHeader() {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const isAuthenticated = useAuthStore((s) => s.isAuthenticated);
  const isAdmin = useAuthStore((s) => s.isAdmin);
  const user = useAuthStore((s) => s.user);
  const clear = useAuthStore((s) => s.clear);

  const handleSignOut = async () => {
    try {
      await logoutApi();
    } catch {
      // Signing out locally still works when the request does not get through.
    }
    wsManager.deactivate();
    // Leave the page before the session goes, and let that render first: otherwise the guard
    // on a signed-in page sends the tab to /login?redirect=<that page>, and the next person to
    // sign in lands there.
    flushSync(() => navigate('/login'));
    clear();
    // Orders and notifications are cached without the user in their key: whoever signs in
    // next on this tab must not be shown the last person's.
    queryClient.clear();
  };

  return (
    <header className="nav">
      <div className="nav__in">
        <Link to="/" className="nav__brand">
          AuctionHub
        </Link>

        {/* Nothing but sign-in and registration can be seen signed out. */}
        {isAuthenticated && (
          <>
            <NavLink to="/" end className="nav__link">
              Lots
            </NavLink>
            <NavLink to="/profile" className="nav__link">
              My orders
            </NavLink>
          </>
        )}
        {isAdmin && (
          <NavLink to="/admin" className="nav__link">
            Admin
          </NavLink>
        )}

        <div className="nav__end">
          {isAuthenticated ? (
            <>
              <NotificationBell />
              <span className="num">
                {user?.username}, paddle {user?.id}
              </span>
              <button type="button" className="nav__button" onClick={handleSignOut}>
                Sign out
              </button>
            </>
          ) : (
            <>
              <NavLink to="/login" className="nav__link">
                Sign in
              </NavLink>
              <NavLink to="/register" className="nav__link">
                Register
              </NavLink>
            </>
          )}
        </div>
      </div>
    </header>
  );
}

export default SiteHeader;
