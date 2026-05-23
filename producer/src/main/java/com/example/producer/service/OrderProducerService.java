package com.example.producer.service;

import com.example.producer.model.Order;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Slf4j @Service @RequiredArgsConstructor
public class OrderProducerService {
  private final KafkaTemplate<String, Order> kafkaTemplate;

  @Value("${app.topic}") private String topic;

  public void send(Order order) {
    order.ensureTimestamp();
    // Key by userId so the same user lands in the same partition (required for windowed fraud detection)
    kafkaTemplate.send(topic, order.getUserId(), order)
      .whenComplete((res, ex) -> {
        if (ex != null) log.error("Send failed for {}", order.getOrderId(), ex);
        else log.info("Sent order {} -> partition {} offset {}",
            order.getOrderId(), res.getRecordMetadata().partition(), res.getRecordMetadata().offset());
      });
  }
}
