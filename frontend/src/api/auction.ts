import { get, post } from './client';
import type {
  Auction,
  BidHistoryItem,
  PageResponse,
  PlaceBidRequest,
  PlaceBidResponse,
} from '@/types';

/** The most lots GET /api/auctions returns in one page. */
export const MAX_AUCTION_PAGE = 100;

/**
 * GET /api/auctions?page=&size=
 *
 * Every lot whatever its status, newest first. The pages list lots from here and not from
 * GET /api/auctions/hot, which returns only the few lots with the most bids, from a cache
 * that can be half a minute old.
 */
export function listAuctions(page = 0, size = 20): Promise<PageResponse<Auction>> {
  return get<PageResponse<Auction>>('/api/auctions', { page, size });
}

/**
 * GET /api/auctions/{id}
 */
export function getAuction(id: number | string): Promise<Auction> {
  return get<Auction>(`/api/auctions/${id}`);
}

/**
 * GET /api/auctions/{auctionId}/bids?page=&size=
 */
export function listBids(
  auctionId: number | string,
  page = 0,
  size = 20,
): Promise<PageResponse<BidHistoryItem>> {
  return get<PageResponse<BidHistoryItem>>(`/api/auctions/${auctionId}/bids`, { page, size });
}

/**
 * POST /api/auctions/{auctionId}/bids
 */
export function placeBid(
  auctionId: number | string,
  payload: PlaceBidRequest,
): Promise<PlaceBidResponse> {
  return post<PlaceBidResponse>(`/api/auctions/${auctionId}/bids`, payload);
}