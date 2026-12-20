package com.auction.ticket.repository;

import com.auction.ticket.domain.entity.TicketStock;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

public interface TicketStockMapper extends BaseMapper<TicketStock> {

    @Select("SELECT * FROM ticket_stock WHERE event_id = #{eventId}")
    List<TicketStock> findByEventId(@Param("eventId") Long eventId);

    @Select("SELECT * FROM ticket_stock WHERE event_id = #{eventId} AND ticket_type = #{ticketType}")
    TicketStock findByEventIdAndTicketType(@Param("eventId") Long eventId, @Param("ticketType") String ticketType);

    // The only statement that takes stock. The WHERE clause makes check-and-reserve one atomic
    // statement, so it holds whether or not Redis has already admitted the request and whether
    // or not Redis was right. Returns 0 when the row does not have the units: callers must
    // treat that as "out of stock", never ignore it. There is deliberately no unguarded variant.
    @Update("UPDATE ticket_stock SET reserved_quantity = reserved_quantity + #{quantity}, version = version + 1 " +
            "WHERE id = #{id} AND total_quantity - reserved_quantity - sold_quantity >= #{quantity}")
    int incrementReservedIfAvailable(@Param("id") Long id, @Param("quantity") int quantity);

    @Update("UPDATE ticket_stock SET reserved_quantity = reserved_quantity - #{quantity}, sold_quantity = sold_quantity + #{quantity}, version = version + 1 WHERE id = #{id} AND reserved_quantity >= #{quantity}")
    int decrementReservedAndIncrementSold(@Param("id") Long id, @Param("quantity") int quantity);

    @Update("UPDATE ticket_stock SET reserved_quantity = reserved_quantity - #{quantity}, version = version + 1 WHERE id = #{id} AND reserved_quantity >= #{quantity}")
    int decrementReserved(@Param("id") Long id, @Param("quantity") int quantity);

    // Pessimistic-lock benchmark variant: locks the stock row for the whole transaction.
    @Select("SELECT * FROM ticket_stock WHERE event_id = #{eventId} AND ticket_type = #{ticketType} FOR UPDATE")
    TicketStock findForUpdate(@Param("eventId") Long eventId, @Param("ticketType") String ticketType);
}
