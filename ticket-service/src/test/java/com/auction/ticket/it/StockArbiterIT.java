package com.auction.ticket.it;

import com.auction.common.exception.BusinessException;
import com.auction.ticket.controller.dto.CreateTicketRequest;
import com.auction.ticket.controller.dto.ReserveRequest;
import com.auction.ticket.controller.dto.TicketStockResponse;
import com.auction.ticket.domain.entity.Reservation;
import com.auction.ticket.domain.entity.TicketStock;
import com.auction.ticket.domain.enums.ReservationStatus;
import com.auction.ticket.repository.ReservationMapper;
import com.auction.ticket.repository.TicketStockMapper;
import com.auction.ticket.service.RedisKeys;
import com.auction.ticket.service.impl.TicketStockServiceImpl;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import java.math.BigDecimal;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Stock is taken in more than one way: a buyer reserves on general sale, and an auction
 * settlement reserves the winner's ticket. Both must answer to the same two checks, the Redis
 * counter that admits the request and the guarded UPDATE in MySQL that has the last word, or
 * one path sells what the other already gave away.
 *
 * <p>Each test here breaks one way the two used to drift apart and checks that the
 * ticket_stock row never claims more than it has.
 */
class StockArbiterIT extends AbstractTicketServiceIT {

    @Autowired
    private TicketStockServiceImpl ticketStockService;
    @Autowired
    private TicketStockMapper stockMapper;
    @Autowired
    private ReservationMapper reservationMapper;
    @Autowired
    private StringRedisTemplate redis;
    @Autowired
    private JdbcTemplate jdbc;

    /** The oversell that needs no concurrency at all: two paths, one ticket. */
    @Test
    void publicReserve_afterSettlementTookTheLastTicket_isRefused() {
        TicketStockResponse created = createStock(930001L, "LOT", 1);

        // An auction settles on this ticket type: the winner's ticket is reserved.
        ticketStockService.settleReserve(930001L, created.getStockId(), 42L, 1);

        // The same ticket type is on general sale, and there is nothing left of it.
        assertThatThrownBy(() -> ticketStockService.reserve(43L, reserveRequest(930001L, "LOT", 1)))
                .isInstanceOfSatisfying(BusinessException.class,
                        e -> assertThat(e.getCode()).isEqualTo(400));

        TicketStock after = stockMapper.selectById(created.getStockId());
        assertThat(after.getReservedQuantity()).isEqualTo(1);
        assertThat(after.getReservedQuantity() + after.getSoldQuantity())
                .as("never more claimed than exists")
                .isLessThanOrEqualTo(after.getTotalQuantity());
        assertThat(redisStock(930001L, "LOT")).as("Redis knows the ticket is gone").isEqualTo("0");
    }

    /**
     * Redis is the fast check, not the record. If it ever believes in stock that MySQL does not
     * have (it lost its last writes in a crash, or the counter was edited), the UPDATE in MySQL
     * must still refuse.
     */
    @Test
    void reserve_whenRedisOverReports_isStoppedByTheMySqlGuard() {
        TicketStockResponse created = createStock(930002L, "GA", 2);
        ticketStockService.reserve(50L, reserveRequest(930002L, "GA", 2));

        redis.opsForValue().set(RedisKeys.stock(930002L, "GA"), "3");

        assertThatThrownBy(() -> ticketStockService.reserve(51L, reserveRequest(930002L, "GA", 1)))
                .isInstanceOfSatisfying(BusinessException.class,
                        e -> assertThat(e.getCode()).isEqualTo(400));

        TicketStock after = stockMapper.selectById(created.getStockId());
        assertThat(after.getReservedQuantity()).isEqualTo(2);
        assertThat(reservationsOf(created.getStockId())).hasSize(1);
        // The refused request hands back what it took. It does not try to repair the counter.
        assertThat(redisStock(930002L, "GA")).isEqualTo("3");
    }

    /** The last line: no statement at all, from this service or by hand, can oversell the row. */
    @Test
    void ticketStockRow_cannotBeWrittenIntoAnOversoldState() {
        Long id = createStock(930003L, "GA", 5).getStockId();

        assertThatThrownBy(() -> jdbc.update(
                "UPDATE ticket_stock SET reserved_quantity = total_quantity + 1 WHERE id = ?", id))
                .isInstanceOf(DataAccessException.class)
                .hasMessageContaining("chk_ticket_stock_not_oversold");
        assertThatThrownBy(() -> jdbc.update(
                "UPDATE ticket_stock SET reserved_quantity = 3, sold_quantity = 3 WHERE id = ?", id))
                .isInstanceOf(DataAccessException.class)
                .hasMessageContaining("chk_ticket_stock_not_oversold");
        assertThatThrownBy(() -> jdbc.update(
                "UPDATE ticket_stock SET reserved_quantity = -1 WHERE id = ?", id))
                .isInstanceOf(DataAccessException.class)
                .hasMessageContaining("chk_ticket_stock_non_negative");
        assertThatThrownBy(() -> jdbc.update(
                "UPDATE ticket_stock SET sold_quantity = -1 WHERE id = ?", id))
                .isInstanceOf(DataAccessException.class)
                .hasMessageContaining("chk_ticket_stock_non_negative");

        // A legal change still goes through: the whole stock, part reserved and part sold.
        assertThat(jdbc.update(
                "UPDATE ticket_stock SET reserved_quantity = 2, sold_quantity = 3 WHERE id = ?", id))
                .isEqualTo(1);
    }

    /**
     * Confirming turns reserved units into sold ones. If the row is not holding the units of a
     * reservation that says PENDING, the confirm must fail as a whole: the reservation may not
     * become CONFIRMED while sold_quantity stays where it was.
     */
    @Test
    void confirm_whenTheRowDoesNotHoldTheUnits_failsAndLeavesTheReservationPending() {
        TicketStockResponse created = createStock(930005L, "GA", 3);
        Long reservationId = ticketStockService
                .reserve(60L, reserveRequest(930005L, "GA", 2)).getReservationId();

        // The row loses a unit it should be holding (a manual correction gone wrong, a bug elsewhere).
        jdbc.update("UPDATE ticket_stock SET reserved_quantity = 1 WHERE id = ?", created.getStockId());

        assertThatThrownBy(() -> ticketStockService.confirm(60L, reservationId))
                .isInstanceOfSatisfying(BusinessException.class,
                        e -> assertThat(e.getCode()).isEqualTo(500));

        assertThat(reservationMapper.findById(reservationId).getStatus())
                .as("the status change was rolled back with the failed confirm")
                .isEqualTo(ReservationStatus.PENDING);
        TicketStock after = stockMapper.selectById(created.getStockId());
        assertThat(after.getSoldQuantity()).isZero();
        assertThat(after.getReservedQuantity()).isEqualTo(1);
    }

    /** Both paths at once, on one ticket type, for more tickets than there are. */
    @Test
    void concurrentPublicAndSettlementReserves_neverOversell_andRedisMatchesMySql() throws Exception {
        final long eventId = 930004L;
        final String ticketType = "MIXED";
        final int totalStock = 60;
        final int attemptsPerPath = 120;
        final Long stockId = createStock(eventId, ticketType, totalStock).getStockId();

        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger soldOut = new AtomicInteger();
        AtomicInteger unexpected = new AtomicInteger();

        ExecutorService pool = Executors.newFixedThreadPool(32);
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(attemptsPerPath * 2);
        for (int i = 0; i < attemptsPerPath * 2; i++) {
            final long userId = 2000L + i;
            final boolean settlement = i % 2 == 0;
            pool.submit(() -> {
                try {
                    startGate.await();
                    if (settlement) {
                        // An auction of its own each time, with this user as its winner.
                        ticketStockService.settleReserve(userId, stockId, userId, 1);
                    } else {
                        ticketStockService.reserve(userId, reserveRequest(eventId, ticketType, 1));
                    }
                    succeeded.incrementAndGet();
                } catch (BusinessException e) {
                    if (e.getCode() == 400) {
                        soldOut.incrementAndGet();
                    } else {
                        unexpected.incrementAndGet();
                    }
                } catch (Exception e) {
                    unexpected.incrementAndGet();
                } finally {
                    done.countDown();
                }
            });
        }
        startGate.countDown();
        assertThat(done.await(120, TimeUnit.SECONDS)).as("all attempts finished").isTrue();
        pool.shutdownNow();

        assertThat(unexpected.get()).as("no unexpected errors").isZero();
        assertThat(succeeded.get()).as("exactly the available stock was reserved").isEqualTo(totalStock);
        assertThat(soldOut.get()).isEqualTo(attemptsPerPath * 2 - totalStock);

        TicketStock stock = stockMapper.selectById(stockId);
        assertThat(stock.getReservedQuantity()).isEqualTo(totalStock);
        assertThat(stock.getSoldQuantity()).isZero();
        assertThat(reservationsOf(stockId)).hasSize(totalStock);
        assertThat(redisStock(eventId, ticketType)).as("Redis and MySQL agree: nothing left").isEqualTo("0");
    }

    private TicketStockResponse createStock(long eventId, String ticketType, int total) {
        CreateTicketRequest create = new CreateTicketRequest();
        create.setEventId(eventId);
        create.setTicketType(ticketType);
        create.setTotalQuantity(total);
        create.setPrice(new BigDecimal("50.00"));
        return ticketStockService.createTicketStock(create);
    }

    private static ReserveRequest reserveRequest(long eventId, String ticketType, int quantity) {
        ReserveRequest request = new ReserveRequest();
        request.setEventId(eventId);
        request.setTicketType(ticketType);
        request.setQuantity(quantity);
        return request;
    }

    private String redisStock(long eventId, String ticketType) {
        return redis.opsForValue().get(RedisKeys.stock(eventId, ticketType));
    }

    private List<Reservation> reservationsOf(Long stockId) {
        return reservationMapper.selectList(new QueryWrapper<Reservation>().eq("stock_id", stockId));
    }
}
