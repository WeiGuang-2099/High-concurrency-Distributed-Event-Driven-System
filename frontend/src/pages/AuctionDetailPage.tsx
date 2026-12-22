import { useCallback, useEffect, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { getAuction, listBids, placeBid } from '@/api/auction';
import BidLadder from '@/components/auction/BidLadder';
import PaddlePanel from '@/components/auction/PaddlePanel';
import StageBar from '@/components/auction/StageBar';
import { useNow } from '@/hooks/useNow';
import { useStompSubscription } from '@/hooks/useStompSubscription';
import {
  deadlineOf,
  isBiddable,
  opensAtOf,
  priceToBeat,
  secondsUntil,
  stageOf,
} from '@/lib/auction';
import { formatMoney } from '@/lib/money';
import { toast } from '@/lib/toast';
import { useAuthStore } from '@/store/authStore';
import type {
  AuctionExpiredMessage,
  AuctionSettledMessage,
  BidHistoryItem,
  BidUpdateMessage,
  OutbidNotificationMessage,
} from '@/types';

/** How often a lot is re-read while it is due to open or to close and has not yet. */
const OVERDUE_POLL_MS = 2000;

/**
 * A lot's page: the stage it is in, the bid ladder, and the viewer's paddle.
 *
 * REST:
 *   GET  /api/auctions/{id}          -> the lot
 *   GET  /api/auctions/{id}/bids     -> its latest bids
 *   POST /api/auctions/{id}/bids     -> place a bid
 *
 * The page is only reached signed in: the gateway answers none of these without a token.
 *
 * WebSocket subscriptions:
 *   /topic/auction/{id}             -> BidUpdateMessage (a new bid)
 *   /topic/auction/{id}/outbid      -> OutbidNotificationMessage
 *   /topic/auction/{id}/settled     -> AuctionSettledMessage
 *   /topic/auction/{id}/expired     -> AuctionExpiredMessage
 */
export default function AuctionDetailPage() {
  const { id } = useParams<{ id: string }>();
  const auctionId = id!;
  const queryClient = useQueryClient();
  const me = useAuthStore((s) => s.user);
  const myUserId = me?.id;
  const myUsername = me?.username;
  const now = useNow();

  // The bids on screen: what the server last listed, plus any that arrived since.
  const [liveBids, setLiveBids] = useState<BidHistoryItem[]>([]);
  const [pendingAmount, setPendingAmount] = useState<number | null>(null);

  const {
    data: auction,
    dataUpdatedAt: auctionAnsweredAt,
    isLoading: auctionLoading,
    // There is nothing to show. A lot that only could not be read again stays on screen.
    isLoadingError: auctionError,
  } = useQuery({
    queryKey: ['auction', auctionId],
    queryFn: () => getAuction(auctionId),
    enabled: !!auctionId,
  });

  const { data: bidsPage } = useQuery({
    queryKey: ['bids', auctionId],
    queryFn: () => listBids(auctionId, 0, 20),
    enabled: !!auctionId,
  });

  const refreshLot = useCallback(() => {
    queryClient.invalidateQueries({ queryKey: ['auction', auctionId] });
    queryClient.invalidateQueries({ queryKey: ['bids', auctionId] });
  }, [auctionId, queryClient]);

  // What the server lists replaces what was collected from the socket in the meantime.
  // Starts undefined, not at the current answer, so an answer already cached on mount is taken.
  const [listedPage, setListedPage] = useState<typeof bidsPage>();
  if (bidsPage !== listedPage) {
    setListedPage(bidsPage);
    if (bidsPage?.items) {
      setLiveBids(bidsPage.items);
    }
  }

  /** Put a bid at the top of the ladder at once, without waiting for the list to be re-read. */
  const showBid = useCallback((bid: BidHistoryItem) => {
    setLiveBids((prev) => {
      const highest = prev[0]?.amount ?? 0;
      // Already shown (the socket and the POST answer both report a bid), or out of date.
      if (bid.amount <= highest) return prev;
      return [bid, ...prev];
    });
  }, []);

  const bidMutation = useMutation({
    mutationFn: (amount: number) => placeBid(auctionId, { amount }),
    onMutate: (amount) => setPendingAmount(amount),
    onSuccess: (placed) => {
      showBid({
        bidderId: placed.bidderId,
        bidderUsername: myUsername ?? '',
        amount: placed.amount,
        bidTime: placed.bidTime,
      });
      toast.success(`Bid placed at ${formatMoney(placed.amount)}.`);
    },
    // A refused bid usually means the price moved; either way, show the lot as it now is.
    onSettled: () => {
      setPendingAmount(null);
      refreshLot();
    },
  });

  const handleBid = (amount: number) => bidMutation.mutate(amount);

  /* ------------------- WebSocket handlers ------------------- */

  const handleBidUpdate = useCallback(
    (msg: BidUpdateMessage) => {
      setLiveBids((prev) => {
        const highest = prev[0]?.amount ?? 0;
        if (msg.amount <= highest) return prev;
        // The message carries the bidder's full username and no id. The bid list masks
        // names ("b*n") and the room goes by paddle number, so the name is not kept: unless
        // the bid is the viewer's own, the rung has no paddle until the list is re-read,
        // which refreshLot() below starts at once.
        return [
          {
            bidderId: msg.bidderName === myUsername ? (myUserId ?? 0) : 0,
            bidderUsername: '',
            amount: msg.amount,
            bidTime: msg.timestamp,
          },
          ...prev,
        ];
      });
      refreshLot();
    },
    [myUserId, myUsername, refreshLot],
  );

  const handleOutbid = useCallback(
    (msg: OutbidNotificationMessage) => {
      // The topic is shared by everyone watching the lot; only the bidder who lost the lead
      // is told so.
      if (msg.outbidUserId !== myUserId) return;
      toast.error(
        `Paddle ${msg.newBidderId} bid ${formatMoney(msg.newAmount)}.`,
        'You have been outbid',
      );
      queryClient.invalidateQueries({ queryKey: ['notifications'] });
    },
    [myUserId, queryClient],
  );

  const handleSettled = useCallback(
    (msg: AuctionSettledMessage) => {
      if (msg.winnerId === myUserId) {
        toast.success(
          'Your order for this lot is waiting in My orders.',
          `Sold to you for ${formatMoney(msg.finalAmount)}`,
        );
      } else {
        toast.info(`Sold to paddle ${msg.winnerId} for ${formatMoney(msg.finalAmount)}.`);
      }
      refreshLot();
      queryClient.invalidateQueries({ queryKey: ['notifications'] });
      queryClient.invalidateQueries({ queryKey: ['orders'] });
    },
    [myUserId, queryClient, refreshLot],
  );

  const handleExpired = useCallback(
    (_msg: AuctionExpiredMessage) => {
      toast.info('This lot closed without a sale.');
      refreshLot();
    },
    [refreshLot],
  );

  useStompSubscription<BidUpdateMessage>(
    auction ? `/topic/auction/${auctionId}` : null,
    handleBidUpdate,
  );
  useStompSubscription<OutbidNotificationMessage>(
    auction ? `/topic/auction/${auctionId}/outbid` : null,
    handleOutbid,
  );
  useStompSubscription<AuctionSettledMessage>(
    auction ? `/topic/auction/${auctionId}/settled` : null,
    handleSettled,
  );
  useStompSubscription<AuctionExpiredMessage>(
    auction ? `/topic/auction/${auctionId}/expired` : null,
    handleExpired,
  );

  /* ------------------- what to draw ------------------- */

  const deadline = auction ? deadlineOf(auction, auctionAnsweredAt) : 0;
  const opensAt = auction ? opensAtOf(auction, auctionAnsweredAt) : 0;
  const secondsLeft = auction ? secondsUntil(deadline, now) : 0;
  const stage = auction ? stageOf(auction.status, secondsLeft) : 'pending';

  // The lot is due to change and has not yet: its opening time has come and it is still
  // PENDING (nothing is pushed when a lot opens), or its clock is at zero and it is still
  // ACTIVE or SETTLING (in case the push that announces the result does not arrive). Ask
  // again until the service has moved it on.
  const overdue = stage === 'closing' || (stage === 'pending' && opensAt > 0 && now >= opensAt);
  useEffect(() => {
    if (!overdue) return;
    const timer = window.setInterval(refreshLot, OVERDUE_POLL_MS);
    return () => window.clearInterval(timer);
  }, [overdue, refreshLot]);

  if (auctionError) {
    return (
      <div className="page">
        <div className="notice">
          <p className="notice__title">Lot {auctionId} could not be shown</p>
          <p>There is no lot with this number, or the auction service did not answer.</p>
          <div className="actions">
            <Link className="btn" to="/">
              See the open lots
            </Link>
          </div>
        </div>
      </div>
    );
  }

  if (auctionLoading || !auction) {
    return (
      <div className="page">
        <p className="waiting" aria-busy="true">
          Fetching lot {auctionId}
        </p>
      </div>
    );
  }

  // A bid can reach the page over the socket before the lot itself has been re-read.
  const topBid = liveBids[0];
  const price = Math.max(priceToBeat(auction), topBid?.amount ?? 0);
  const leaderId =
    topBid && topBid.amount >= price
      ? topBid.bidderId || undefined
      : auction.currentHighestBidderId;
  const iHaveBid = myUserId != null && liveBids.some((b) => b.bidderId === myUserId);

  return (
    <div className="page">
      <header className="lothead">
        <p className="lothead__no">Lot {auction.id}</p>
        <h1 className="h1">{auction.eventName}</h1>
        {auction.description && <p className="lothead__desc">{auction.description}</p>}
      </header>

      <StageBar
        auction={auction}
        stage={stage}
        secondsLeft={secondsLeft}
        opensAt={opensAt}
        deadline={deadline}
      />

      <div className="room">
        <BidLadder
          auction={auction}
          opensAt={opensAt}
          bids={liveBids}
          totalBids={Math.max(bidsPage?.total ?? 0, liveBids.length)}
          price={price}
          biddable={isBiddable(stage)}
          myUserId={myUserId}
          pendingAmount={pendingAmount}
          onBid={handleBid}
        />
        <PaddlePanel
          auction={auction}
          stage={stage}
          opensAt={opensAt}
          price={price}
          leaderId={leaderId}
          hasBids={liveBids.length > 0 || auction.currentHighestBid != null}
          myUserId={myUserId}
          iHaveBid={iHaveBid}
          pendingAmount={pendingAmount}
          onBid={handleBid}
        />
      </div>
    </div>
  );
}
