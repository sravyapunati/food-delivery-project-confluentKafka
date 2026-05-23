package com.example.consumer.service;

import com.example.consumer.model.Order;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class OrderConsumerService {

  @KafkaListener(topics = "${app.topic}", groupId = "orders-consumer")
  public void onOrder(@Payload Order order, Acknowledgment ack) {
    try {
      log.info("ORDER {} | user={} | restaurant={} | amount={} | city={}",
          order.getOrderId(), order.getUserId(), order.getRestaurant(),
          order.getAmount(), order.getCity());

      // Simulate downstream failure to demo retry+DLT
      if (order.getAmount() != null && order.getAmount() < 0) {
        throw new IllegalStateException("Negative amount: " + order.getAmount());
      }

      ack.acknowledge();
    } catch (Exception e) {
      log.error("Failed to process order {} - will retry then DLT", order.getOrderId(), e);
      throw e; // triggers DefaultErrorHandler -> retries -> DLT
    }
  }

  @KafkaListener(topics = "orders.DLT", groupId = "orders-dlt-monitor")
  public void onDlt(@Payload Order order) {
    log.warn("DLT received order: {}", order);
  }
}
