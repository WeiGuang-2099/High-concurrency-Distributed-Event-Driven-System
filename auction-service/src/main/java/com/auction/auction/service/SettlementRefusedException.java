package com.auction.auction.service;

/**
 * There is no ticket to be had for the winner, and none is held: ticket-service said so, or
 * the lot does not name a ticket type to begin with. Every other failure leaves open what
 * has been done and is not one of these.
 */
public class SettlementRefusedException extends RuntimeException {

    public SettlementRefusedException(String message) {
        super(message);
    }

    public SettlementRefusedException(String message, Throwable cause) {
        super(message, cause);
    }
}
