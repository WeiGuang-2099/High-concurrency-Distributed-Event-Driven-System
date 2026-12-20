import { Outlet } from 'react-router-dom';
import { IS_DEMO } from '@/lib/demo';
import SiteHeader from './SiteHeader';

/**
 * Shell of the bidder pages: the navigation bar and the routed page under it.
 */
export function MainLayout() {
  return (
    <>
      <a className="skip" href="#main">
        Skip to the page content
      </a>
      <SiteHeader />
      {IS_DEMO && (
        <div className="demobar">
          <p className="demobar__in">
            Demo: the backend is simulated in this browser tab and the other bidders are scripted.
            Reloading the page starts it over.
          </p>
        </div>
      )}
      <main id="main">
        <Outlet />
      </main>
    </>
  );
}

export default MainLayout;
