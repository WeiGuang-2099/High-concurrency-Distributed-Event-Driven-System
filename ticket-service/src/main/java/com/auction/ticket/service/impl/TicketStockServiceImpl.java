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
    @SuppressWarnings("unchecked")
    @Transactional
    public ReserveResponse reserve(Long userId, ReserveRequest request) {
        if (!ready.get()) {
            throw new BusinessException(503, "Service is initializing, please retry");
        }

        final String stockKey = RedisKeys.stock(request.getEventId(), request.getTicketType());
        final int requestedQuantity = request.getQuantity();

        List<Object> result;
        try {
            result = (List<Object>) redis.execute(
                    reserveTicketScript,
                    List.of(stockKey),
                    String.valueOf(requestedQuantity));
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

        // Redis deducted successfully. If the MySQL transaction below fails and rolls back,
        // we MUST compensate Redis (Spring transactions do not cover Redis operations).
        // Register a rollback hook BEFORE doing MySQL work so any failure path is covered.
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCompletion(int status) {
                if (status != TransactionSynchronization.STATUS_COMMITTED) {
                    log.warn("MySQL tx rolled back after Redis deduction; compensating Redis: key={}, qty={}",
                            stockKey, requestedQuantity);
                    rollbackRedis(stockKey, requestedQuantity);
                }
            }
        });

        TicketStock stock = stockMapper.findByEventIdAndTicketType(
                request.getEventId(), request.getTicketType());
        if (stock == null) {
            // rollbackRedis will be triggered by afterCompletion(ROLLED_BACK) above
            throw new BusinessException(404, "Ticket stock not found");
        }

        Reservation reservation = new Reservation();
        reservation.setStockId(stock.getId());
        reservation.setUserId(userId);
        reservation.setQuantity(requestedQuantity);
        reservation.setStatus(ReservationStatus.PENDING);
        reservation.setExpireAt(LocalDateTime.now().plusMinutes(RESERVATION_TIMEOUT_MINUTES));
        reservationMapper.insert(reservation);

        stockMapper.incrementReserved(stock.getId(), requestedQuantity);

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
        stockMapper.decrementReservedAndIncrementSold(reservation.getStockId(), reservation.getQuantity());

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

    @Override
    @Transactional
    public Long settleReserve(Long ticketTypeId, Long userId, int quantity) {
        TicketStock stock = stockMapper.selectById(ticketTypeId);
        if (stock == null) {
            throw new BusinessException(404, "Ticket stock not found");
        }

        // Fast-fail on an obviously depleted read; the guarded UPDATE below is the
        // authoritative check (read-then-act alone would be a concurrent oversell window).
        int available = stock.getTotalQuantity() - stock.getReservedQuantity() - stock.getSoldQuantity();
        if (available < quantity) {
            throw new BusinessException(400, "Out of stock");
        }

        Reservation reservation = new Reservation();
        reservation.setStockId(stock.getId());
        reservation.setUserId(userId);
        reservation.setQuantity(quantity);
        reservation.setStatus(ReservationStatus.PENDING);
        reservation.setExpireAt(LocalDateTime.now().plusMinutes(RESERVATION_TIMEOUT_MINUTES));
        reservationMapper.insert(reservation);

        int rows = stockMapper.incrementReservedIfAvailable(stock.getId(), quantity);
        if (rows == 0) {
            // Concurrent settle depleted the stock after our read; rollback removes the insert.
            throw new BusinessException(400, "Out of stock");
        }

        log.info("Settle-reserved {} tickets for stockId={}, userId={}, reservationId={}",
                quantity, stock.getId(), userId, reservation.getId());

        return reservation.getId();
    }

    /**
     * Compensation for {@link #settleReserve}: releases a settlement reservation when the
     * downstream order creation failed. This is MySQL-only on purpose -- settleReserve never
     * touched Redis (it is a pure MySQL reserve), so compensating Redis here would over-refund
     * stock. Idempotent via {@code updateStatusIfPending}: a reservation that is already
     * CANCELLED/CONFIRMED is a no-op, so the saga can retry the release safely.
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
        log.info("Settle-released reservation id={}, stockId={}, qty={}",
                reservationId, reservation.getStockId(), reservation.getQuantity());
    }

    // Benchmark-only variant: pure MySQL with SELECT ... FOR UPDATE (no Redis). Both this and
    // the Lua reserve() prevent oversell; this one serializes every concurrent reserve on the
    // stock row's lock for the whole transaction, which is the throughput contrast we measure.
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
        stockMapper.incrementReserved(stock.getId(), qty);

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
