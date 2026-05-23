package com.example.producer.controller;

import com.example.producer.model.Order;
import com.example.producer.service.OrderProducerService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {
  private final OrderProducerService producer;

  @PostMapping
  public ResponseEntity<Map<String, String>> create(@RequestBody Order order) {
    if (order.getOrderId() == null) order.setOrderId(UUID.randomUUID().toString());
    producer.send(order);
    return ResponseEntity.accepted().body(Map.of("status", "queued", "orderId", order.getOrderId()));
  }

  /** Generate N random orders for load/fraud testing. */
  @PostMapping("/simulate/{count}")
  public ResponseEntity<Map<String, Integer>> simulate(@PathVariable int count) {
    String[] cities = {"Mumbai", "Delhi", "Bangalore", "Pune"};
    String[] rest   = {"Pizza Hub", "BurgerKing", "Sushi9", "TacoBell"};
    for (int i = 0; i < count; i++) {
      Order o = Order.builder()
        .orderId(UUID.randomUUID().toString())
        .userId("U-" + ThreadLocalRandom.current().nextInt(1, 20))
        .restaurant(rest[i % rest.length])
        .amount(ThreadLocalRandom.current().nextDouble(100, 2000))
        .city(cities[i % cities.length])
        .build();
      producer.send(o);
    }
    return ResponseEntity.ok(Map.of("sent", count));
  }
}
