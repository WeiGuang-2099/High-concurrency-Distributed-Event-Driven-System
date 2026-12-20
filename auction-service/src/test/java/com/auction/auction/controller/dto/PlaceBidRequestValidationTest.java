package com.auction.auction.controller.dto;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A bid is accepted in Redis before MySQL sees it, so the request is the only place an
 * amount the columns cannot hold can be turned away.
 */
@DisplayName("PlaceBidRequest - the amount fits the column")
class PlaceBidRequestValidationTest {

    private static ValidatorFactory factory;
    private static Validator validator;

    @BeforeAll
    static void setUp() {
        factory = Validation.buildDefaultValidatorFactory();
        validator = factory.getValidator();
    }

    @AfterAll
    static void tearDown() {
        factory.close();
    }

    @Test
    @DisplayName("an ordinary amount passes, up to the largest the column holds")
    void amountsThatFit() {
        assertThat(violatedFields("150.50")).isEmpty();
        assertThat(violatedFields("150")).isEmpty();
        assertThat(violatedFields("99999999.99")).isEmpty();
    }

    @Test
    @DisplayName("no amount, zero and negative amounts are refused")
    void missingOrNotPositive() {
        assertThat(violatedFields(null)).containsExactly("amount");
        assertThat(violatedFields("0")).containsExactly("amount");
        assertThat(violatedFields("-5.00")).containsExactly("amount");
    }

    @Test
    @DisplayName("an amount too large for DECIMAL(10, 2) is refused, not accepted and then unrecordable")
    void tooLargeForTheColumn() {
        assertThat(violatedFields("100000000")).containsExactly("amount");
        assertThat(violatedFields("1E+9")).containsExactly("amount");
    }

    @Test
    @DisplayName("more than two decimals are refused, so Redis and MySQL never hold different amounts")
    void moreThanTwoDecimals() {
        assertThat(violatedFields("150.505")).containsExactly("amount");
    }

    private static Set<String> violatedFields(String amount) {
        PlaceBidRequest request = new PlaceBidRequest();
        request.setAmount(amount == null ? null : new BigDecimal(amount));
        return validator.validate(request).stream()
                .map(ConstraintViolation::getPropertyPath)
                .map(Object::toString)
                .collect(Collectors.toSet());
    }
}
