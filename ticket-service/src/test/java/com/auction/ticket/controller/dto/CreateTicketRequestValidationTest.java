package com.auction.ticket.controller.dto;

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

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("CreateTicketRequest - 票价校验")
class CreateTicketRequestValidationTest {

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
    @DisplayName("带正数票价的请求通过校验")
    void validRequest_passes() {
        assertThat(violatedFields(request(new BigDecimal("89.50")))).isEmpty();
    }

    @Test
    @DisplayName("没有票价 - 拒绝")
    void missingPrice_isRejected() {
        assertThat(violatedFields(request(null))).containsExactly("price");
    }

    @Test
    @DisplayName("票价为 0 或负数 - 拒绝")
    void zeroOrNegativePrice_isRejected() {
        assertThat(violatedFields(request(BigDecimal.ZERO))).containsExactly("price");
        assertThat(violatedFields(request(new BigDecimal("-1.00")))).containsExactly("price");
    }

    @Test
    @DisplayName("票价超过两位小数或超出列宽 - 拒绝，而不是被数据库悄悄四舍五入")
    void priceThatDoesNotFitTheColumn_isRejected() {
        assertThat(violatedFields(request(new BigDecimal("89.505")))).containsExactly("price");
        assertThat(violatedFields(request(new BigDecimal("123456789.00")))).containsExactly("price");
    }

    private static CreateTicketRequest request(BigDecimal price) {
        CreateTicketRequest request = new CreateTicketRequest();
        request.setEventId(100L);
        request.setTicketType("VIP");
        request.setTotalQuantity(10);
        request.setPrice(price);
        return request;
    }

    private static Set<String> violatedFields(CreateTicketRequest request) {
        return validator.validate(request).stream()
                .map(ConstraintViolation::getPropertyPath)
                .map(Object::toString)
                .collect(java.util.stream.Collectors.toSet());
    }
}
