import { Link } from 'react-router-dom';
import { useQuery } from '@tanstack/react-query';
import { MAX_AUCTION_PAGE, listAuctions } from '@/api/auction';
import LotRow from '@/components/auction/LotRow';
import { useNow } from '@/hooks/useNow';
import { opensAtOf } from '@/lib/auction';
import { useAuthStore } from '@/store/authStore';


/**
 * Home page: the lots that are taking bids, the one closing soonest first, then the lots that
 * have not opened yet.
 *
 * Endpoint: GET /api/auctions?page=&size=. It lists every lot whatever its status, so the
 * closed ones are left out here.
 */
export default function HomePage() {
  const isAdmin = useAuthStore((s) => s.isAdmin);
  const now = useNow();

  const {
    data: page,
    dataUpdatedAt,
    isLoading,
    isError,
    refetch,
  } = useQuery({
    queryKey: ['auctions', 'list'],
    queryFn: () => listAuctions(0, MAX_AUCTION_PAGE),
    // Prices here are not pushed; re-read the list so a row does not sit at an old bid.
    refetchInterval: 20_000,
  });

  const lots = page?.items;
  const open = lots
    ?.filter((a) => a.status === 'ACTIVE')
    .sort((a, b) => a.remainingSeconds - b.remainingSeconds);
  const upcoming = lots
    ?.filter((a) => a.status === 'PENDING')
    .sort((a, b) => opensAtOf(a, dataUpdatedAt) - opensAtOf(b, dataUpdatedAt));

  return (
    <div className="page">
      <header className="page__head">
        <h1 className="h1">Open lots</h1>
        <p className="lede">
          Each lot goes to the highest bidder when its clock runs out. Pick one to see the bids
          and place your own.
        </p>
      </header>

      {isLoading && (
        <p className="waiting" aria-busy="true">
          Fetching the lots
        </p>
      )}

      {isError && (
        <div className="notice notice--alert">
          <p className="notice__title">The lots could not be loaded</p>
          <p>The auction service did not answer. It may still be starting.</p>
          <div className="actions">
            <button type="button" className="btn" onClick={() => refetch()}>
              Try again
            </button>
          </div>
        </div>
      )}

      {open && open.length === 0 && (
        <div className="notice">
          <p className="notice__title">No lots are open right now</p>
          <p>
            {upcoming && upcoming.length > 0
              ? 'The lots below open later. They move up here when bidding starts.'
              : 'New lots appear here as soon as bidding on them opens.'}
          </p>
          {isAdmin && (
            <div className="actions">
              <Link className="btn" to="/admin/auctions/create">
                Create a lot
              </Link>
            </div>
          )}
        </div>
      )}

      {open && open.length > 0 && (
        <ul className="lots">
          {open.map((auction) => (
            <li key={auction.id}>
              <LotRow auction={auction} answeredAt={dataUpdatedAt} now={now} />
            </li>
          ))}
        </ul>
      )}

      {upcoming && upcoming.length > 0 && (
        <section className="page__section" aria-labelledby="upcoming-heading">
          <h2 className="h2" id="upcoming-heading">
            Not open yet
          </h2>
          <ul className="lots">
            {upcoming.map((auction) => (
              <li key={auction.id}>
                <LotRow auction={auction} answeredAt={dataUpdatedAt} now={now} />
              </li>
            ))}
          </ul>
        </section>
      )}
    </div>
  );
}
