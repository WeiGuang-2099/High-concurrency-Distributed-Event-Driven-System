# Architecture Decision Records

Decisions that shaped this system, in [Nygard format](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions).
Only decisions with a real alternative are recorded — see [ADR-0001](0001-record-architecture-decisions.md)
for what qualifies. Where a decision rests on a measurement, the ADR cites the number so it can be
re-checked rather than believed.

| # | Decision | Status |
|---|----------|--------|
| [0001](0001-record-architecture-decisions.md) | Record architecture decisions | Accepted |
| [0002](0002-redis-lua-for-oversell-protection.md) | Guard limited stock with a Redis Lua script, not a database lock | Accepted |
| [0003](0003-replace-seata-with-compensation-saga.md) | Replace Seata AT with an application-level compensation saga | Accepted (supersedes Seata AT; its compensation is replaced by 0010) |
| [0004](0004-eureka-and-config-server-over-nacos.md) | Use Eureka + Spring Cloud Config instead of Nacos | Accepted (supersedes Nacos) |
| [0005](0005-redis-stream-outbox-for-bid-durability.md) | Make accepted bids durable with a Redis Stream outbox | Accepted |
| [0006](0006-dead-letter-rather-than-skip.md) | A consumer that cannot process an event must dead-letter it, never skip it | Accepted |
| [0007](0007-transactional-outbox-for-mysql-backed-paths.md) | Use a transactional outbox table on the MySQL-backed paths | Accepted (ticket done; order/auction open) |
| [0008](0008-gateway-allow-list-and-canonical-paths.md) | The gateway routes an allow-list and refuses paths that are not canonical | Accepted |
| [0009](0009-winner-from-the-closing-snapshot.md) | The winner of an auction is read from Redis, in the step that closes it | Accepted |
| [0010](0010-settlement-goes-forward.md) | A settlement goes forward until the order exists, and takes nothing back | Accepted (replaces the compensation in 0003) |

Three of these record a reversal (0003, 0004, 0010), and two record a bug class that survived a first fix
(0005, 0006). 0005 and 0007 are two outbox implementations in one system, and the reason there are
two — different sources of truth — is the interesting part. 0008 replaces a deny-list that five
different requests got around. 0009 is what 0005 left open: once a bid is accepted before MySQL
knows it, MySQL cannot be the one to say who won. 0010 takes back half of 0003: undoing a step is
only safe if it is known what the next one did. That is the point of keeping them: the
reasoning that led somewhere wrong, or somewhere unobvious, is worth more than a tidy story.
