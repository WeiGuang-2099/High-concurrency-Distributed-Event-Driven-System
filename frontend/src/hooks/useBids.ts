import { useCallback } from 'react';
import { useQuery, useQueryClient, type Query } from '@tanstack/react-query';
import { listBids } from '@/api/auction';
import type { Auction, BidHistoryItem } from '@/types';

/** What is known of the bids on a lot. The cache keeps it, so it outlives the page. */
interface KnownBids {
  /** The latest bids the server lists, and how many it has in all. */
  listed: BidHistoryItem[];
  total: number;
  /** Higher bids that the page was told of and the list does not have yet. */
  unlisted: (BidHistoryItem & { toldAt: number })[];
}

const NOTHING: KnownBids = { listed: [], total: 0, unlisted: [] };

/**
 * Up to its highest bid the list has the last word. A bid that it has reached is no longer
 * kept apart, so that it goes when the list no longer has it.
 */
function dropReached({ listed, total, unlisted }: KnownBids): KnownBids {
  const highest = Math.max(0, ...listed.map((bid) => bid.amount));
  return { listed, total, unlisted: unlisted.filter((bid) => bid.amount > highest) };
}

const SHORTEST_PAUSE_MS = 50;
/** As often as the home page asks for the lots. */
const LONGEST_PAUSE_MS = 20_000;
const GIVE_UP_AFTER_MS = 5 * 60_000;

/**
 * How long after its last answer the list is read again, if nothing else has it read before.
 *
 * Mostly it has a pushed bid within 50 ms. If not, it gets as long again as it has been behind
 * by then, 20 seconds at the most. So a short delay stays short on the page, and a list that is
 * far behind is not read over and over for every bid that comes in. After five minutes a
 * missing bid is given up, until the next one comes in.
 */
function readAgainAfter({ state }: Query<KnownBids>): number | false {
  if (state.status === 'error') return LONGEST_PAUSE_MS;
  const unlisted = state.data?.unlisted ?? [];
  if (unlisted.length === 0) return false;
  const missingFor = unlisted.map((bid) => state.dataUpdatedAt - bid.toldAt);
  if (Math.min(...missingFor) > GIVE_UP_AFTER_MS) return false;
  return Math.min(Math.max(...missingFor, SHORTEST_PAUSE_MS), LONGEST_PAUSE_MS);
}

/**
 * The bids on a lot, highest first: the latest ones the server lists and, above them, those the
 * page was told of and the list does not have yet.
 *
 * Two services handle an accepted bid, and neither waits for the other: notification-service
 * pushes it to the page, auction-service writes the row that the list is read from. So a list
 * that is read right after a push may not have that bid. It is read again until it does.
 *
 * @param lot The lot itself, once it is known.
 */
export function useBids(auctionId: string, lot: Auction | undefined) {
  const queryClient = useQueryClient();

  const { data: known = NOTHING } = useQuery({
    queryKey: ['bids', auctionId],
    queryFn: async () => {
      const { items, total } = await listBids(auctionId, 0, 20);
      // Looked up only now: a bid may have come in while the list was being read.
      const { unlisted } = queryClient.getQueryData<KnownBids>(['bids', auctionId]) ?? NOTHING;
      return dropReached({ listed: items, total, unlisted });
    },
    enabled: !!auctionId,
    // While the page was closed nobody told it of new bids.
    refetchOnMount: 'always',
    // Unlike the default, this also tries a list again that could never be read: the lot was
    // found, so its number is right.
    refetchInterval: lot ? readAgainAfter : false,
  });

  /**
   * Shows a bid at once, without waiting for the list. The viewer's own bid comes twice, with
   * the answer to it and with the push, and is shown once.
   */
  const showBid = useCallback(
    (bid: BidHistoryItem) => {
      queryClient.setQueryData<KnownBids>(['bids', auctionId], (before = NOTHING) =>
        before.unlisted.some(({ amount }) => amount === bid.amount)
          ? before
          : dropReached({
              ...before,
              unlisted: [...before.unlisted, { ...bid, toldAt: Date.now() }],
            }),
      );
    },
    [auctionId, queryClient],
  );

  // Once the lot has closed it says itself which bid was the highest. If the page was told of a
  // higher one, that one did not count.
  const closed = lot && lot.status !== 'PENDING' && lot.status !== 'ACTIVE';
  const finalBid = closed ? (lot.currentHighestBid ?? 0) : Infinity;
  const unlisted = known.unlisted.filter((bid) => bid.amount <= finalBid);

  return {
    // The list comes in the order in which the bids were written. That can be another one.
    bids: [...unlisted, ...known.listed].sort((a, b) => b.amount - a.amount),
    /** How many bids the lot has in all; `bids` may be only the latest of them. */
    total: known.total + unlisted.length,
    showBid,
  };
}
