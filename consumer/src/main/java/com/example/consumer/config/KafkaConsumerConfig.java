package com.example.consumer.config;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.context.annotation.*;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.*;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConsumerConfig {

  /**
   * Retry failed records with FixedBackOff(2s, 3 attempts).
   * After exhausting retries, publish to orders.DLT (Dead Letter Topic).
   */
  @Bean
  public DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> template) {
    DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
      template,
      (record, ex) -> new org.apache.kafka.common.TopicPartition("orders.DLT", record.partition())
    );
    return new DefaultErrorHandler(recoverer, new FixedBackOff(2000L, 3));
  }
}
