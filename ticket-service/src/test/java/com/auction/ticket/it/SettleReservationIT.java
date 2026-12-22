package com.auction.ticket.it;

import com.auction.common.exception.BusinessException;
import com.auction.ticket.controller.InternalTicketController;
import com.auction.ticket.controller.dto.CreateTicketRequest;
import com.auction.ticket.controller.dto.ReserveRequest;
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
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.DockerClientFactory;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Ticket-side participant of the settlement saga against real MySQL and Redis:
 * settleReserve must be atomic under depletion and take the ticket from both stores, once per
 * auction however often it is asked, and settleRelease must give it back to both, once.
 *
 * <p>The stock is created the way the admin API creates it, so its Redis counter exists.
 * These tests used to insert the row directly, which left Redis out of the picture and hid
 * that settlement never told Redis what it had taken.
 */
class SettleReservationIT extends AbstractTicketServiceIT {

    @Autowired
    private InternalTicketController settlementEndpoint;
    @Autowired
    private TicketStockServiceImpl ticketStockService;
    @Autowired
    private TicketStockMapper stockMapper;
    @Autowired
    private ReservationMapper reservationMapper;
    @Autowired
    private StringRedisTemplate redis;

    @Test
    void settleRelease_givesTheTicketBack_andIsIdempotent() {
        Long stockId = createStock(920001L, 5);

        Long reservationId = settleReserve(920001L, stockId, 42L);
        assertThat(reservationId).isNotNull();
        assertThat(stockMapper.selectById(stockId).getReservedQuantity()).isEqualTo(1);
        assertThat(redisStock(920001L)).as("settlement takes the ticket from Redis too").isEqualTo("4");

        ticketStockService.settleRelease(reservationId);
        assertThat(stockMapper.selectById(stockId).getReservedQuantity()).isZero();
        Reservation reservation = reservationMapper.findById(reservationId);
        assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.CANCELLED);
        assertThat(redisStock(920001L)).as("the release gives them back to Redis").isEqualTo("5");

        // Releasing again must not give the stock back a second time, in either store.
        ticketStockService.settleRelease(reservationId);
        assertThat(stockMapper.selectById(stockId).getReservedQuantity()).isZero();
        assertThat(redisStock(920001L)).isEqualTo("5");

        // Unknown reservation: treated as already released, not an error.
        ticketStockService.settleRelease(99999999L);
    }

    @Test
    void settleReserve_depletion_rejectsWithoutOversell() {
        Long stockId = createStock(920002L, 1);

        Long first = settleReserve(920002L, stockId, 42L);
        assertThat(first).isNotNull();

        assertThatThrownBy(() -> settleReserve(920003L, stockId, 43L))
                .isInstanceOfSatisfying(BusinessException.class,
                        e -> assertThat(e.getCode()).isEqualTo(400));

        TicketStock after = stockMapper.selectById(stockId);
        assertThat(after.getReservedQuantity()).isEqualTo(1);
        assertThat(after.getTotalQuantity() - after.getReservedQuantity() - after.getSoldQuantity())
                .isZero();
        // The refused second settlement leaves Redis where the first one put it.
        assertThat(redisStock(920002L)).isEqualTo("0");
    }

    /**
     * auction-service asks again whenever it does not know what became of its last request,
     * for instance when the answer was lost. The ticket it got the first time was the last one,
     * so a second look at the stock would tell the winner there is none left.
     */
    @Test
    void askingAgainForTheSameAuction_returnsTheSameReservation_evenForTheLastTicket() {
        Long stockId = createStock(920010L, 1);

        Long first = settleReserve(920010L, stockId, 42L);
        Long second = settleReserve(920010L, stockId, 42L);

        assertThat(second).isEqualTo(first);
        assertOneTicketTaken(920010L, stockId, 1);

        // The same once the winner has paid and the ticket is issued.
        ticketStockService.confirm(42L, first);
        assertThat(settleReserve(920010L, stockId, 42L)).isEqualTo(first);
        assertThat(stockMapper.selectById(stockId).getReservedQuantity()).isZero();
        assertThat(stockMapper.selectById(stockId).getSoldQuantity()).isEqualTo(1);
    }

    /** A first request that is still running and its retry. With one ticket both must get it. */
    @Test
    void twoRequestsForTheSameAuctionAtOnce_takeOneTicket() throws Exception {
        for (int round = 0; round < 20; round++) {
            long auctionId = 921000L + round;
            Long stockId = createStock(auctionId, 1);

            List<Long> reservations = atOnce(2, () -> settleReserve(auctionId, stockId, 42L));

            assertThat(reservations).as("round %s", round).hasSize(2);
            assertThat(reservations.get(0)).isEqualTo(reservations.get(1));
            assertOneTicketTaken(auctionId, stockId, 1);
        }
    }

    @Test
    void differentAuctionsOnOneTicketType_getATicketEach() {
        Long stockId = createStock(920020L, 5);

        Long first = settleReserve(920020L, stockId, 42L);
        Long second = settleReserve(920021L, stockId, 42L);

        assertThat(second).isNotEqualTo(first);
        assertThat(stockMapper.selectById(stockId).getReservedQuantity()).isEqualTo(2);
        assertThat(redisStock(920020L)).isEqualTo("3");
    }

    /** A refusal must not use the auction up: a ticket can free up, and then it is asked for again. */
    @Test
    void anAuctionThatWasRefused_getsATicketOnceThereIsOne() {
        Long stockId = createStock(920030L, 1);
        Long inTheWay = settleReserve(920031L, stockId, 7L);
        assertThatThrownBy(() -> settleReserve(920030L, stockId, 42L))
                .isInstanceOfSatisfying(BusinessException.class, e -> assertThat(e.getCode()).isEqualTo(400));

        ticketStockService.settleRelease(inTheWay);

        assertThat(settleReserve(920030L, stockId, 42L)).isNotNull();
        assertThat(stockMapper.selectById(stockId).getReservedQuantity()).isEqualTo(1);
        assertThat(redisStock(920030L)).isEqualTo("0");
    }

    /**
     * The counter in Redis can be too low: a request ran into its timeout after the script had
     * taken a ticket, or a hold lapsed and the count did not go back up. A buyer is turned away
     * for that. A winner would be turned away at every retry until the lot is given up, over a
     * ticket that is there.
     */
    @Test
    void aTicketThatRedisHasLostSightOf_goesToTheWinner() {
        Long stockId = createStock(920050L, 1);
        redis.opsForValue().set(RedisKeys.stock(920050L, "AUCTION"), "0");
        Long stockIdWithoutCounter = createStock(920051L, 1);
        redis.delete(RedisKeys.stock(920051L, "AUCTION"));

        assertThat(settleReserve(920050L, stockId, 42L)).isNotNull();
        assertThat(settleReserve(920051L, stockIdWithoutCounter, 42L)).isNotNull();

        assertThat(stockMapper.selectById(stockId).getReservedQuantity()).isEqualTo(1);
        assertThat(stockMapper.selectById(stockIdWithoutCounter).getReservedQuantity()).isEqualTo(1);
        // It was the last one, and no buyer is offered it either.
        assertThatThrownBy(() -> ticketStockService.reserve(43L, oneTicketFor(920050L)))
                .isInstanceOfSatisfying(BusinessException.class, e -> assertThat(e.getCode()).isEqualTo(400));
    }

    /** Redis stops answering in the middle of it all. The next request finds the ticket held. */
    @Test
    void whileRedisDoesNotAnswer_theWinnerStillGetsOneTicket() {
        Long stockId = createStock(920060L, 1);

        DockerClientFactory.lazyClient().pauseContainerCmd(REDIS.getContainerId()).exec();
        Long reservationId;
        try {
            reservationId = settleReserve(920060L, stockId, 42L);
        } finally {
            DockerClientFactory.lazyClient().unpauseContainerCmd(REDIS.getContainerId()).exec();
        }

        assertThat(settleReserve(920060L, stockId, 42L)).isEqualTo(reservationId);
        assertThat(stockMapper.selectById(stockId).getReservedQuantity()).isEqualTo(1);
    }

    /**
     * The answer to a repeated request is "you hold this ticket". It would be wrong for a
     * reservation that has been given back, and for one that belongs to somebody else.
     */
    @Test
    void aReservationThatIsNotHeldForThisWinner_isNotHandedOut() {
        Long stockId = createStock(920040L, 5);
        settleReserve(920040L, stockId, 42L);
        assertThatThrownBy(() -> settleReserve(920040L, stockId, 43L))
                .as("the same auction with another winner")
                .isInstanceOfSatisfying(BusinessException.class, e -> assertThat(e.getCode()).isEqualTo(409));
        Long otherStockId = createStock(920042L, 5);
        assertThatThrownBy(() -> settleReserve(920040L, otherStockId, 42L))
                .as("the same auction with another ticket type")
                .isInstanceOfSatisfying(BusinessException.class, e -> assertThat(e.getCode()).isEqualTo(409));

        Long released = settleReserve(920041L, stockId, 42L);
        ticketStockService.settleRelease(released);
        assertThatThrownBy(() -> settleReserve(920041L, stockId, 42L))
                .as("a reservation that was released")
                .isInstanceOfSatisfying(BusinessException.class, e -> assertThat(e.getCode()).isEqualTo(409));

        assertThat(stockMapper.selectById(stockId).getReservedQuantity()).isEqualTo(1);
        assertThat(redisStock(920040L)).isEqualTo("4");
    }

    /** What auction-service sends when a lot has closed with a winner. */
    private Long settleReserve(long auctionId, Long stockId, long winnerId) {
        Object reservationId = settlementEndpoint.settleReserve(Map.of(
                        "auctionId", auctionId, "ticketTypeId", stockId, "winnerId", winnerId, "quantity", 1))
                .getBody().getData().get("reservationId");
        return Long.valueOf(reservationId.toString());
    }

    private void assertOneTicketTaken(long eventId, Long stockId, int total) {
        assertThat(stockMapper.selectById(stockId).getReservedQuantity()).isEqualTo(1);
        assertThat(redisStock(eventId)).isEqualTo(String.valueOf(total - 1));
        assertThat(reservationMapper.selectCount(new QueryWrapper<Reservation>().eq("stock_id", stockId)))
                .isEqualTo(1);
    }

    /** Runs the call on so many threads together. A call that fails fails the test. */
    private static <T> List<T> atOnce(int threads, Callable<T> call) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<T>> running = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                running.add(pool.submit(() -> {
                    start.await();
                    return call.call();
                }));
            }
            start.countDown();
            List<T> results = new ArrayList<>();
            for (Future<T> one : running) {
                results.add(one.get(30, TimeUnit.SECONDS));
            }
            return results;
        } finally {
            pool.shutdownNow();
        }
    }

    private Long createStock(long eventId, int total) {
        CreateTicketRequest create = new CreateTicketRequest();
        create.setEventId(eventId);
        create.setTicketType("AUCTION");
        create.setTotalQuantity(total);
        create.setPrice(new BigDecimal("50.00"));
        return ticketStockService.createTicketStock(create).getStockId();
    }

    private static ReserveRequest oneTicketFor(long eventId) {
        ReserveRequest request = new ReserveRequest();
        request.setEventId(eventId);
        request.setTicketType("AUCTION");
        request.setQuantity(1);
        return request;
    }

    private String redisStock(long eventId) {
        return redis.opsForValue().get(RedisKeys.stock(eventId, "AUCTION"));
    }
}
