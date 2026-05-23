package com.example.producer.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.*;

@Configuration
public class KafkaProducerConfig {
  @Bean
  public NewTopic ordersTopic() {
    return new NewTopic("orders", 3, (short) 1);
  }
}
