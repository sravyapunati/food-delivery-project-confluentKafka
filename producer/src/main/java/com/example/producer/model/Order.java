package com.example.producer.model;

import lombok.*;
import java.time.Instant;

@Data @NoArgsConstructor @AllArgsConstructor @Builder
public class Order {
  private String orderId;
  private String userId;
  private String restaurant;
  private Double amount;
  private String city;
  private String timestamp;

  public void ensureTimestamp() {
    if (timestamp == null || timestamp.isBlank()) {
      timestamp = Instant.now().toString();
    }
  }
}
