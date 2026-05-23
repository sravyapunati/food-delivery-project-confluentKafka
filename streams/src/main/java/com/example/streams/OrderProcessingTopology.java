package com.example.streams;

import lombok.*;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.springframework.context.annotation.*;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.time.Duration;

/**
 * Kafka Streams topology:
 *  - reads from `orders`
 *  - emits to `orders.high-value` when amount > 1000
 *  - emits to `orders.fraud` when same userId places > 3 orders within 2 minutes (tumbling window)
 */
@Slf4j
@Configuration
public class OrderProcessingTopology {

  @Data @NoArgsConstructor @AllArgsConstructor
  public static class Order {
    private String orderId, userId, restaurant, city, timestamp;
    private Double amount;
  }

  @Bean
  public KStream<String, Order> kStream(StreamsBuilder builder) {
    JsonSerde<Order> orderSerde = new JsonSerde<>(Order.class);
    orderSerde.configure(java.util.Map.of("spring.json.trusted.packages", "*"), false);

    KStream<String, Order> orders = builder.stream(
        "orders", Consumed.with(Serdes.String(), orderSerde));

    // 1. High-value branch
    orders.filter((k, v) -> v != null && v.getAmount() != null && v.getAmount() > 1000)
          .peek((k, v) -> log.info("HIGH-VALUE: {} ₹{}", v.getOrderId(), v.getAmount()))
          .to("orders.high-value", Produced.with(Serdes.String(), orderSerde));

    // 2. Fraud detection — same user > 3 orders in 2-min tumbling window
    orders
      .groupByKey(Grouped.with(Serdes.String(), orderSerde))
      .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(2), Duration.ofSeconds(30)))
      .count(Materialized.as("orders-per-user-2min"))
      .toStream()
      .filter((wk, count) -> count != null && count > 3)
      .peek((wk, count) -> log.warn("FRAUD: user {} placed {} orders in 2min window {}",
          wk.key(), count, wk.window()))
      .map((wk, count) -> {
        Order alert = new Order();
        alert.setUserId(wk.key());
        alert.setOrderId("FRAUD-" + wk.window().start());
        alert.setAmount((double) count);
        alert.setCity("N/A");
        alert.setRestaurant("FRAUD-ALERT");
        alert.setTimestamp(java.time.Instant.now().toString());
        return KeyValue.pair(wk.key(), alert);
      })
      .to("orders.fraud", Produced.with(Serdes.String(), orderSerde));

    return orders;
  }
}
