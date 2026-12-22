package com.auction.auction.service;

import com.auction.auction.client.OrderFeignClient;
import com.auction.auction.client.TicketFeignClient;
import com.auction.common.dto.ApiResponse;
import feign.FeignException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;

/**
 * The two calls between a closed lot and its order: reserve the winner's ticket, then create
 * the winner's order. A saga instead of a distributed transaction (docs/adr/0003), and one that
 * only goes forward (docs/adr/0010).
 *
 * <p>Both services answer a repeated request with what the first one made. An attempt that
 * failed anywhere is therefore repeated from the start, and nothing is taken back in between.
 * Releasing the ticket when the order call fails looks tidy and is wrong: a call can fail after
 * the order was made, and then the winner would have an order to pay and no ticket behind it.
 */
@Service
public class SettlementService {

    private static final Logger log = LoggerFactory.getLogger(SettlementService.class);

    private final TicketFeignClient ticketFeignClient;
    private final OrderFeignClient orderFeignClient;

    public SettlementService(TicketFeignClient ticketFeignClient,
                             OrderFeignClient orderFeignClient) {
        this.ticketFeignClient = ticketFeignClient;
        this.orderFeignClient = orderFeignClient;
    }

    /**
     * One attempt. When it returns, the order exists.
     *
     * @throws SettlementRefusedException if there is no ticket for this lot; none is held then
     * @throws RuntimeException           if anything else failed, which leaves open how far the
     *                                    attempt got
     */
    public void settle(Long auctionId, Long winnerId, BigDecimal amount, Long ticketTypeId) {
        Long reservationId = reserveTicket(auctionId, winnerId, ticketTypeId);
        createOrder(auctionId, winnerId, amount);
        log.info("Settlement done: auction={}, winner={}, amount={}, reservationId={}",
                auctionId, winnerId, amount, reservationId);
    }

    private Long reserveTicket(Long auctionId, Long winnerId, Long ticketTypeId) {
        if (ticketTypeId == null) {
            throw new SettlementRefusedException("the lot has no ticket type");
        }

        Map<String, Object> request = new HashMap<>();
        request.put("auctionId", auctionId);
        request.put("winnerId", winnerId);
        request.put("ticketTypeId", ticketTypeId);
        request.put("quantity", 1);

        ApiResponse<Map<String, Object>> answer;
        try {
            answer = ticketFeignClient.settleReserve(request);
        } catch (FeignException.FeignClientException e) {
            // Any 4xx: sold out, no such ticket type, or a reservation that was given back.
            // A 5xx, a timeout and a lost connection are other exceptions.
            throw new SettlementRefusedException("ticket-service refused: " + e.getMessage(), e);
        }
        if (answer == null || answer.getCode() != 200 || answer.getData() == null
                || answer.getData().get("reservationId") == null) {
            throw new IllegalStateException("ticket-service gave no reservation: " + answer);
        }
        return Long.valueOf(answer.getData().get("reservationId").toString());
    }

    private void createOrder(Long auctionId, Long winnerId, BigDecimal amount) {
        Map<String, Object> request = new HashMap<>();
        request.put("auctionId", auctionId);
        request.put("winnerId", winnerId);
        request.put("amount", amount);

        ApiResponse<Map<String, Object>> answer = orderFeignClient.createAuctionOrder(request);
        if (answer == null || answer.getCode() != 200) {
            throw new IllegalStateException("order-service gave no order: " + answer);
        }
    }
}
