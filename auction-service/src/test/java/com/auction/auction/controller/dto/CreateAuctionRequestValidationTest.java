package com.auction.auction.controller.dto;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** A lot without a ticket type takes bids like any other and then has nothing to hand over. */
@DisplayName("CreateAuctionRequest - a lot has to name its ticket type")
class CreateAuctionRequestValidationTest {

    @Test
    void ticketTypeIsRequired() {
        assertThat(violatedFields(77L)).isEmpty();
        assertThat(violatedFields(null)).containsExactly("ticketTypeId");
    }

    private static Set<String> violatedFields(Long ticketTypeId) {
        CreateAuctionRequest request = new CreateAuctionRequest();
        request.setEventName("Front row pair");
        request.setTicketTypeId(ticketTypeId);
        request.setStartingPrice(new BigDecimal("100.00"));
        request.setStartTime(LocalDateTime.of(2030, 1, 1, 10, 0));
        request.setEndTime(LocalDateTime.of(2030, 1, 1, 11, 0));
        try (ValidatorFactory factory = Validation.buildDefaultValidatorFactory()) {
            return factory.getValidator().validate(request).stream()
                    .map(ConstraintViolation::getPropertyPath)
                    .map(Object::toString)
                    .collect(Collectors.toSet());
        }
    }
}
