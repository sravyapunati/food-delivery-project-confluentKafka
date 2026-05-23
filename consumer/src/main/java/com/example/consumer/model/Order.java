package com.example.consumer.model;
import lombok.*;

@Data @NoArgsConstructor @AllArgsConstructor
public class Order {
  private String orderId;
  private String userId;
  private String restaurant;
  private Double amount;
  private String city;
  private String timestamp;
}
