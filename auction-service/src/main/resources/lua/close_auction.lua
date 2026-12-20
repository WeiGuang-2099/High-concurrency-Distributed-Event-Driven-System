-- KEYS[1] auction status key  (e.g. auction:42:status)
-- KEYS[2] auction highest hash (fields: bidder_id, amount, bid_time)
--
-- Returns a Lua table {found, bidderId, amount, bidTime}
--   found     1 = Redis holds this auction's bidding state, 0 = it does not
--   bidderId  id of the highest bidder, '' if nobody has bid
--   amount    highest amount; the starting price if nobody has bid; '' if not found
--   bidTime   epoch millis of the highest bid, '0' if nobody has bid
--
-- Closing the auction and reading who won are one step. place_bid.lua accepts a bid
-- only while the status is ACTIVE, and Redis runs scripts one at a time, so every bid
-- ran either before this script, and is then accounted for in the highest hash, or
-- after it, and was then refused. There is no bid that got a 201 and is missing from
-- what this returns. The MySQL bid table cannot make that promise: it is filled
-- later, through the outbox stream, the relay, Kafka and a consumer.
--
-- Running it again returns the same answer. The status is already CLOSED and nothing
-- can change the hash any more, which is what lets a close that was interrupted
-- between Redis and MySQL be finished by the next attempt.
--
-- found = 0 means Redis lost the auction (a flush, a restore from an old snapshot).
-- The status is set to CLOSED all the same, and the caller has to decide the winner
-- from whatever record it has left.

redis.call('SET', KEYS[1], 'CLOSED')

if redis.call('EXISTS', KEYS[2]) == 0 then
    return {0, '', '', ''}
end

local highest = redis.call('HMGET', KEYS[2], 'bidder_id', 'amount', 'bid_time')
return {1, highest[1] or '', highest[2] or '', highest[3] or ''}
