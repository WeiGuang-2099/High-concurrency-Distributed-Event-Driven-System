package com.auction.ticket.it;

import com.auction.common.exception.BusinessException;
import com.auction.ticket.controller.dto.CreateTicketRequest;
import com.auction.ticket.domain.entity.Reservation;
import com.auction.ticket.domain.entity.TicketStock;
import com.auction.ticket.domain.enums.ReservationStatus;
import com.auction.ticket.repository.ReservationMapper;
import com.auction.ticket.repository.TicketStockMapper;
import com.auction.ticket.service.RedisKeys;
import com.auction.ticket.service.impl.TicketStockServiceImpl;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Ticket-side participant of the settlement saga against real MySQL and Redis:
 * settleReserve must be atomic under depletion and take the ticket from both stores, and
 * settleRelease must be an idempotent compensation (safe for the saga to retry) that gives
 * it back to both, once.
 *
 * <p>The stock is created the way the admin API creates it, so its Redis counter exists.
 * These tests used to insert the row directly, which left Redis out of the picture and hid
 * that settlement never told Redis what it had taken.
 */
class SettleReservationIT extends AbstractTicketServiceIT {

    @Autowired
    private TicketStockServiceImpl ticketStockService;
    @Autowired
    private TicketStockMapper stockMapper;
    @Autowired
    private ReservationMapper reservationMapper;
    @Autowired
    private StringRedisTemplate redis;

    @Test
    void settleRelease_compensates_andIsIdempotent() {
        Long stockId = createStock(920001L, 5);

        Long reservationId = ticketStockService.settleReserve(stockId, 42L, 2);
        assertThat(reservationId).isNotNull();
        assertThat(stockMapper.selectById(stockId).getReservedQuantity()).isEqualTo(2);
        assertThat(redisStock(920001L)).as("settlement takes the tickets from Redis too").isEqualTo("3");

        ticketStockService.settleRelease(reservationId);
        assertThat(stockMapper.selectById(stockId).getReservedQuantity()).isZero();
        Reservation reservation = reservationMapper.findById(reservationId);
        assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.CANCELLED);
        assertThat(redisStock(920001L)).as("the release gives them back to Redis").isEqualTo("5");

        // Saga retry: releasing again must not give the stock back a second time, in either store.
        ticketStockService.settleRelease(reservationId);
        assertThat(stockMapper.selectById(stockId).getReservedQuantity()).isZero();
        assertThat(redisStock(920001L)).isEqualTo("5");

        // Unknown reservation: treated as already released, not an error.
        ticketStockService.settleRelease(99999999L);
    }

    @Test
    void settleReserve_depletion_rejectsWithoutOversell() {
        Long stockId = createStock(920002L, 1);

        Long first = ticketStockService.settleReserve(stockId, 42L, 1);
        assertThat(first).isNotNull();

        assertThatThrownBy(() -> ticketStockService.settleReserve(stockId, 43L, 1))
                .isInstanceOfSatisfying(BusinessException.class,
                        e -> assertThat(e.getCode()).isEqualTo(400));

        TicketStock after = stockMapper.selectById(stockId);
        assertThat(after.getReservedQuantity()).isEqualTo(1);
        assertThat(after.getTotalQuantity() - after.getReservedQuantity() - after.getSoldQuantity())
                .isZero();
        // The refused second settlement leaves Redis where the first one put it.
        assertThat(redisStock(920002L)).isEqualTo("0");
    }

    private Long createStock(long eventId, int total) {
        CreateTicketRequest create = new CreateTicketRequest();
        create.setEventId(eventId);
        create.setTicketType("AUCTION");
        create.setTotalQuantity(total);
        create.setPrice(new BigDecimal("50.00"));
        return ticketStockService.createTicketStock(create).getStockId();
    }

    private String redisStock(long eventId) {
        return redis.opsForValue().get(RedisKeys.stock(eventId, "AUCTION"));
    }
}
