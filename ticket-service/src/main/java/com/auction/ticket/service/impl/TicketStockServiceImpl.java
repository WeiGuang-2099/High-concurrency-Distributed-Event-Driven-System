package com.auction.ticket.service.impl;

import com.auction.ticket.config.RabbitMQConfig;
import com.auction.ticket.controller.dto.CreateTicketRequest;
import com.auction.ticket.controller.dto.ReserveRequest;
import com.auction.ticket.controller.dto.ReserveResponse;
import com.auction.ticket.controller.dto.TicketStockResponse;
import com.auction.ticket.domain.entity.Reservation;
import com.auction.ticket.domain.entity.TicketStock;
import com.auction.ticket.domain.enums.ReservationStatus;
import com.auction.ticket.event.TicketEventProducer;
import com.auction.common.exception.BusinessException;
import com.auction.ticket.repository.ReservationMapper;
import com.auction.ticket.repository.TicketStockMapper;
import com.auction.ticket.service.RedisKeys;
import com.auction.ticket.service.TicketStockService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class TicketStockServiceImpl implements TicketStockService {

    private static final Logger log = LoggerFactory.getLogger(TicketStockServiceImpl.class);
    private static final int RESERVATION_TIMEOUT_MINUTES = 30;

    private final AtomicBoolean ready = new AtomicBoolean(false);

    private final StringRedisTemplate redis;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> reserveTicketScript;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> releaseTicketScript;
    private final TicketStockMapper stockMapper;
    private final ReservationMapper reservationMapper;
    private final TicketEventProducer eventProducer;
    private final RabbitTemplate rabbitTemplate;

    @SuppressWarnings("rawtypes")
    public TicketStockServiceImpl(StringRedisTemplate redis,
                                  DefaultRedisScript<List> reserveTicketScript,
                                  DefaultRedisScript<List> releaseTicketScript,
                                  TicketStockMapper stockMapper,
                                  ReservationMapper reservationMapper,
                                  TicketEventProducer eventProducer,
                                  RabbitTemplate rabbitTemplate) {
        this.redis = redis;
        this.reserveTicketScript = reserveTicketScript;
        this.releaseTicketScript = releaseTicketScript;
        this.stockMapper = stockMapper;
        this.reservationMapper = reservationMapper;
        this.eventProducer = eventProducer;
        this.rabbitTemplate = rabbitTemplate;
    }

    public void markReady() {
        ready.set(true);
    }

    @Override
    public List<TicketStockResponse> getStockByEvent(Long eventId) {
        return stockMapper.findByEventId(eventId).stream()
                .map(this::toStockResponse)
                .toList();
    }

    @Override
    @Transactional
    public ReserveResponse reserve(Long userId, ReserveRequest request) {
        requireReady();

        final String stockKey = RedisKeys.stock(request.getEventId(), request.getTicketType());
        final int requestedQuantity = request.getQuantity();

        takeFromRedis(stockKey, requestedQuantity);

        TicketStock stock = stockMapper.findByEventIdAndTicketType(
                request.getEventId(), request.getTicketType());
        if (stock == null) {
            // The rollback hook registered by takeFromRedis gives the units back.
            throw new BusinessException(404, "Ticket stock not found");
        }

        Reservation reservation = new Reservation();
        reservation.setStockId(stock.getId());
        reservation.setUserId(userId);
        reservation.setQuantity(requestedQuantity);
        reservation.setStatus(ReservationStatus.PENDING);
        reservation.setExpireAt(LocalDateTime.now().plusMinutes(RESERVATION_TIMEOUT_MINUTES));
        reservationMapper.insert(reservation);

        takeFromMySql(stock.getId(), stockKey, requestedQuantity);

        final Long reservationId = reservation.getId();
        // In the transaction, not afterCommit: the event row must commit with the
        // reservation, or a crash between the two loses the event (see OutboxRelay).
        eventProducer.publishStockReserved(
                request.getEventId(), request.getTicketType(),
                reservationId, userId, request.getQuantity());

        // The delayed release message stays in afterCommit: it is a timer, not an event,
        // and there is nothing to gain from scheduling a release for a reservation that
        // may still roll back.
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                rabbitTemplate.convertAndSend(
                        RabbitMQConfig.DELAY_EXCHANGE,
                        RabbitMQConfig.STOCK_RELEASE_ROUTING_KEY,
                        reservationId,
                        msg -> {
                            msg.getMessageProperties().setDelay(RESERVATION_TIMEOUT_MINUTES * 60 * 1000);
                            return msg;
                        });

                log.info("Reserved {} tickets for user={}, event={}, type={}, reservationId={}",
                        request.getQuantity(), userId, request.getEventId(),
                        request.getTicketType(), reservationId);
            }
        });

        return ReserveResponse.builder()
                .reservationId(reservationId)
                .eventId(request.getEventId())
                .ticketType(request.getTicketType())
                .quantity(request.getQuantity())
                .expireAt(reservation.getExpireAt())
                .build();
    }

    @Override
    @Transactional
    public void confirm(Long userId, Long reservationId) {
        Reservation reservation = reservationMapper.findByIdAndUserId(reservationId, userId);
        if (reservation == null) {
            throw new BusinessException(404, "Reservation not found");
        }
        if (reservation.getStatus() != ReservationStatus.PENDING) {
            throw new BusinessException(400, "Reservation is not in PENDING status");
        }

        // CAS guard: the timeout consumer may expire this reservation between our read
        // and this update. If we lost the race, the stock adjustment below must not run.
        int rows = reservationMapper.updateStatusIfPending(reservationId, ReservationStatus.CONFIRMED.name());
        if (rows == 0) {
            throw new BusinessException(409, "Reservation status changed, please retry");
        }
        int stockRows = stockMapper.decrementReservedAndIncrementSold(
                reservation.getStockId(), reservation.getQuantity());
        if (stockRows == 0) {
            // A PENDING reservation means the row is holding its units. If it is not, marking
            // the reservation CONFIRMED anyway would issue a ticket that sold_quantity never
            // counted. Fail instead: the exception rolls the status change back.
            log.error("Stock row does not hold the units of a PENDING reservation: reservationId={}, stockId={}, qty={}",
                    reservationId, reservation.getStockId(), reservation.getQuantity());
            throw new BusinessException(500, "Stock record is inconsistent");
        }

        eventProducer.publishStockConfirmed(reservationId, userId);
        log.info("Confirmed reservation id={}, userId={}", reservationId, userId);
    }

    @Override
    @Transactional
    public void cancel(Long userId, Long reservationId) {
        Reservation reservation = reservationMapper.findByIdAndUserId(reservationId, userId);
        if (reservation == null) {
            throw new BusinessException(404, "Reservation not found");
        }
        if (reservation.getStatus() != ReservationStatus.PENDING) {
            throw new BusinessException(400, "Reservation is not in PENDING status");
        }

        TicketStock stock = stockMapper.selectById(reservation.getStockId());

        // CAS guard, same as confirm(): losing the race against the timeout consumer
        // must not double-release stock (MySQL decrement + Redis refund).
        int rows = reservationMapper.updateStatusIfPending(reservationId, ReservationStatus.CANCELLED.name());
        if (rows == 0) {
            throw new BusinessException(409, "Reservation status changed, please retry");
        }
        stockMapper.decrementReserved(reservation.getStockId(), reservation.getQuantity());

        if (stock != null) {
            // Only compensate Redis AFTER MySQL commits, otherwise a rollback would
            // leave Redis with extra stock (over-refund).
            final TicketStock finalStock = stock;
            eventProducer.publishStockReleased(
                    reservationId, finalStock.getEventId(), finalStock.getTicketType(),
                    reservation.getQuantity(), "CANCELLED");
            // The Redis refund stays in afterCommit: it is not transactional, so refunding
            // before a rollback would hand back stock that was never released.
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    String stockKey = RedisKeys.stock(finalStock.getEventId(), finalStock.getTicketType());
                    rollbackRedis(stockKey, reservation.getQuantity());
                    log.info("Cancelled reservation id={}, userId={}", reservationId, userId);
                }
            });
        }
    }

    @Override
    @Transactional
    public TicketStockResponse createTicketStock(CreateTicketRequest request) {
        TicketStock stock = new TicketStock();
        stock.setEventId(request.getEventId());
        stock.setTicketType(request.getTicketType());
        stock.setPrice(request.getPrice());
        stock.setTotalQuantity(request.getTotalQuantity());
        stock.setReservedQuantity(0);
        stock.setSoldQuantity(0);
        stock.setVersion(0);
        stockMapper.insert(stock);

        String stockKey = RedisKeys.stock(request.getEventId(), request.getTicketType());
        redis.opsForValue().set(stockKey, String.valueOf(request.getTotalQuantity()));

        eventProducer.publishTicketCreated(
                request.getEventId(), request.getTicketType(), request.getTotalQuantity());
        log.info("Created ticket stock: eventId={}, type={}, total={}",
                request.getEventId(), request.getTicketType(), request.getTotalQuantity());

        return toStockResponse(stock);
    }

    /**
     * Reserves the auction winner's ticket, once per auction. auction-service repeats this
     * request until it has an answer, so any call may be one that was served before. It then
     * gets the reservation of that time, and no stock moves.
     *
     * <p>MySQL alone says whether there is a ticket. {@link #reserve} asks Redis first, to keep
     * a crowd of buyers off the row, and a buyer who is turned away because the count in Redis
     * is too low can live with that. A winner could not: every repeat would be told the same,
     * and in the end the lot is given up over a ticket that is there. So here Redis is not
     * asked, only told.
     */
    @Override
    @Transactional
    public Long settleReserve(Long auctionId, Long ticketTypeId, Long userId, int quantity) {
        requireReady();

        TicketStock stock = stockMapper.selectById(ticketTypeId);
        if (stock == null) {
            throw new BusinessException(404, "Ticket stock not found");
        }

        Reservation reservation = new Reservation();
        reservation.setStockId(stock.getId());
        reservation.setUserId(userId);
        reservation.setAuctionId(auctionId);
        reservation.setQuantity(quantity);
        reservation.setStatus(ReservationStatus.PENDING);
        reservation.setExpireAt(LocalDateTime.now().plusMinutes(RESERVATION_TIMEOUT_MINUTES));
        try {
            // Before any stock is touched. The unique key on auction_id lets one request
            // through, and makes a second one for the same auction wait here for its outcome.
            // If stock came first, the second would find the last ticket gone, taken by the
            // first, and tell the winner that there is none.
            reservationMapper.insert(reservation);
        } catch (DuplicateKeyException servedBefore) {
            return reservationHeldFor(auctionId, stock.getId(), userId);
        }

        if (stockMapper.incrementReservedIfAvailable(stock.getId(), quantity) == 0) {
            throw new BusinessException(400, "Out of stock");
        }

        // The ticket type can be on general sale too, and Redis must stop offering this ticket.
        final String stockKey = RedisKeys.stock(stock.getEventId(), stock.getTicketType());
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                countDownInRedis(stockKey, quantity);
            }
        });

        log.info("Settle-reserved {} tickets for auctionId={}, stockId={}, userId={}, reservationId={}",
                quantity, auctionId, stock.getId(), userId, reservation.getId());

        return reservation.getId();
    }

    /**
     * Tells Redis about units that MySQL has given to somebody who did not come through Redis.
     *
     * <p>The count can go below zero for a moment, when Redis has just admitted a buyer for the
     * same unit. MySQL refuses that buyer, who then hands back to Redis what they took, and the
     * count is right again. If Redis cannot be told, it offers a unit too many from here on, and
     * MySQL refuses whoever comes for it.
     */
    private void countDownInRedis(String stockKey, int quantity) {
        try {
            redis.opsForValue().decrement(stockKey, quantity);
        } catch (Exception e) {
            log.error("Redis was not told about a settlement's ticket and still offers it; MySQL does not: "
                    + "key={}, qty={}", stockKey, quantity, e);
        }
    }

    /**
     * What an earlier request reserved for this auction. The answer means "this ticket is held
     * for the winner", so it is refused if the reservation was given back in the meantime, or
     * if it is not this winner's.
     */
    private Long reservationHeldFor(Long auctionId, Long stockId, Long userId) {
        Reservation existing = reservationMapper.findByAuctionIdForShare(auctionId);
        boolean held = existing.getStatus() == ReservationStatus.PENDING
                || existing.getStatus() == ReservationStatus.CONFIRMED;
        if (!held || !existing.getUserId().equals(userId) || !existing.getStockId().equals(stockId)) {
            log.error("Auction {} already has a reservation, and it does not hold stockId={} for userId={}: {}",
                    auctionId, stockId, userId, existing);
            throw new BusinessException(409, "This auction's reservation is not held for this winner");
        }
        log.info("Settle-reserve for auctionId={} was served before: reservationId={}",
                auctionId, existing.getId());
        return existing.getId();
    }

    /**
     * Gives back what {@link #settleReserve} took, in both stores. The settlement itself never
     * does this: it holds on to the ticket and retries (docs/adr/0010). It is for a winner who
     * is not going to get the ticket after all, and nothing calls it for that yet.
     *
     * <p>Idempotent via {@code updateStatusIfPending}: a reservation that is already
     * CANCELLED/CONFIRMED is a no-op, so Redis is given the units back exactly once.
     */
    @Override
    @Transactional
    public void settleRelease(Long reservationId) {
        Reservation reservation = reservationMapper.findById(reservationId);
        if (reservation == null) {
            log.warn("settleRelease: reservation not found, treating as released: id={}", reservationId);
            return;
        }

        int rows = reservationMapper.updateStatusIfPending(reservationId, ReservationStatus.CANCELLED.name());
        if (rows == 0) {
            log.info("settleRelease: reservation not PENDING, nothing to release: id={}, status={}",
                    reservationId, reservation.getStatus());
            return;
        }

        stockMapper.decrementReserved(reservation.getStockId(), reservation.getQuantity());

        TicketStock stock = stockMapper.selectById(reservation.getStockId());
        if (stock != null) {
            final String stockKey = RedisKeys.stock(stock.getEventId(), stock.getTicketType());
            final int quantity = reservation.getQuantity();
            // Redis only after the commit, as in cancel(): giving the units back before a
            // rollback would leave Redis offering stock that MySQL still holds.
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    rollbackRedis(stockKey, quantity);
                }
            });
        }

        log.info("Settle-released reservation id={}, stockId={}, qty={}",
                reservationId, reservation.getStockId(), reservation.getQuantity());
    }

    // Benchmark-only variant: pure MySQL with SELECT ... FOR UPDATE (no Redis). Both this and
    // the Lua reserve() prevent oversell; this one serializes every concurrent reserve on the
    // stock row's lock for the whole transaction, which is the throughput contrast we measure.
    //
    // It leaves the Redis counter alone on purpose, so run it on a ticket type of its own.
    // After it has been used on a type, Redis over-reports that type: reserve() then admits
    // requests in Redis that the guarded UPDATE refuses. Nothing is oversold, but every such
    // request costs a MySQL round trip until the service restarts and re-warms Redis.
    @Override
    @Transactional
    public ReserveResponse reservePessimistic(Long userId, ReserveRequest request) {
        final int qty = request.getQuantity();
        TicketStock stock = stockMapper.findForUpdate(request.getEventId(), request.getTicketType());
        if (stock == null) {
            throw new BusinessException(404, "Ticket stock not found");
        }
        int available = stock.getTotalQuantity() - stock.getReservedQuantity() - stock.getSoldQuantity();
        if (available < qty) {
            throw new BusinessException(400, "Out of stock");
        }

        Reservation reservation = new Reservation();
        reservation.setStockId(stock.getId());
        reservation.setUserId(userId);
        reservation.setQuantity(qty);
        reservation.setStatus(ReservationStatus.PENDING);
        reservation.setExpireAt(LocalDateTime.now().plusMinutes(RESERVATION_TIMEOUT_MINUTES));
        reservationMapper.insert(reservation);
        // The row lock and the check above already make this safe. The guarded UPDATE is used
        // all the same, so that the service has one statement that takes stock and no other.
        if (stockMapper.incrementReservedIfAvailable(stock.getId(), qty) == 0) {
            throw new BusinessException(400, "Out of stock");
        }

        final Long reservationId = reservation.getId();
        eventProducer.publishStockReserved(
                request.getEventId(), request.getTicketType(), reservationId, userId, qty);
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                rabbitTemplate.convertAndSend(
                        RabbitMQConfig.DELAY_EXCHANGE, RabbitMQConfig.STOCK_RELEASE_ROUTING_KEY, reservationId,
                        msg -> {
                            msg.getMessageProperties().setDelay(RESERVATION_TIMEOUT_MINUTES * 60 * 1000);
                            return msg;
                        });
            }
        });

        return ReserveResponse.builder()
                .reservationId(reservationId)
                .eventId(request.getEventId())
                .ticketType(request.getTicketType())
                .quantity(qty)
                .expireAt(reservation.getExpireAt())
                .build();
    }

    /**
     * Until {@link com.auction.ticket.startup.RedisStockWarmer} has rebuilt the Redis counters
     * from MySQL they may be missing or left over from an earlier run, so nothing that takes
     * stock through them may run yet.
     */
    private void requireReady() {
        if (!ready.get()) {
            throw new BusinessException(503, "Service is initializing, please retry");
        }
    }

    /**
     * First half of taking stock for a buyer: the Lua script checks and decrements the counter
     * atomically, so concurrent requests cannot both be admitted for the last unit. Throws when
     * Redis refuses.
     *
     * <p>A Spring transaction does not cover Redis. So once Redis has given the units, the
     * caller's transaction is watched, and if it does not commit they are handed back. The hook
     * is registered here, before any MySQL work, so that every later failure is covered. An
     * answer that comes too late is not: then Redis may have counted down for nobody, and offers
     * a unit too few until the warmer runs again.
     */
    @SuppressWarnings("unchecked")
    private void takeFromRedis(String stockKey, int quantity) {
        List<Object> result;
        try {
            result = (List<Object>) redis.execute(
                    reserveTicketScript,
                    List.of(stockKey),
                    String.valueOf(quantity));
        } catch (Exception e) {
            log.error("Redis execution failed for stock key={}", stockKey, e);
            throw new BusinessException(500, "Stock service unavailable");
        }

        if (result == null || result.size() < 2) {
            throw new BusinessException(500, "Stock evaluation failed");
        }

        long okFlag = ((Number) result.get(0)).longValue();
        if (okFlag != 1L) {
            String code = (String) result.get(1);
            if ("OUT_OF_STOCK".equals(code)) {
                throw new BusinessException(400, "Out of stock");
            }
            throw new BusinessException(404, "Ticket stock not found");
        }

        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCompletion(int status) {
                if (status != TransactionSynchronization.STATUS_COMMITTED) {
                    log.warn("MySQL tx rolled back after Redis deduction; compensating Redis: key={}, qty={}",
                            stockKey, quantity);
                    rollbackRedis(stockKey, quantity);
                }
            }
        });
    }

    /**
     * Second half of taking stock, and the one with the last word: the UPDATE matches only
     * while the row still has the units. Redis has admitted this request already, so a miss
     * here means that it did not know better. Either a settlement has just taken the ticket,
     * which Redis hears after the commit, or the two stores disagree for good (Redis lost
     * writes in a crash, or stock was taken without Redis being told). MySQL is the record, so
     * the request is refused. Its transaction rolls back and the hook from
     * {@link #takeFromRedis} returns what it took; nothing here tries to repair the Redis
     * counter, which the warmer does on restart.
     */
    private void takeFromMySql(Long stockId, String stockKey, int quantity) {
        int rows = stockMapper.incrementReservedIfAvailable(stockId, quantity);
        if (rows == 0) {
            log.warn("Redis admitted a reserve that MySQL has no stock for. A settlement can have taken it "
                    + "at the same moment; if this repeats, the two counters disagree: stockId={}, key={}, qty={}",
                    stockId, stockKey, quantity);
            throw new BusinessException(400, "Out of stock");
        }
    }

    @SuppressWarnings("unchecked")
    private void rollbackRedis(String stockKey, int quantity) {
        try {
            redis.execute(releaseTicketScript, List.of(stockKey), String.valueOf(quantity));
        } catch (Exception e) {
            log.error("Redis rollback failed for key={}, quantity={}", stockKey, quantity, e);
        }
    }

    private TicketStockResponse toStockResponse(TicketStock stock) {
        int available = stock.getTotalQuantity() - stock.getReservedQuantity() - stock.getSoldQuantity();
        return TicketStockResponse.builder()
                .stockId(stock.getId())
                .eventId(stock.getEventId())
                .ticketType(stock.getTicketType())
                .price(stock.getPrice())
                .totalQuantity(stock.getTotalQuantity())
                .availableQuantity(Math.max(0, available))
                .reservedQuantity(stock.getReservedQuantity())
                .soldQuantity(stock.getSoldQuantity())
                .build();
    }
}
