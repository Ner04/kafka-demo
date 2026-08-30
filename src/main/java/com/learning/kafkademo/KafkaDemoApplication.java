package com.learning.kafkademo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

/**
 * A guided tour of Apache Kafka.
 *
 * <p>The code is arranged so that each package maps onto one part of Kafka's mental model:
 *
 * <pre>
 *   config/     topics, producer factories, listener container factories
 *   producer/   how records get INTO a partition
 *   partition/  how Kafka decides WHICH partition
 *   consumer/   how records come OUT, and what a consumer group actually is
 *   admin/      AdminClient: brokers, controller, leaders, ISR, group lag
 *   streams/    stateful stream processing on top of the same topics
 *   web/        REST endpoints that trigger the demos + the live dashboard
 * </pre>
 *
 * <p>Start here: {@code README.md}, then {@code LABS.md}.
 *
 * <p>{@code @EnableKafka} is what activates {@code @KafkaListener} scanning. Spring Boot's
 * autoconfiguration adds it for you; it is written out explicitly here because it is the
 * single annotation that turns a plain Spring app into a Kafka consumer application.
 */
@SpringBootApplication
@EnableKafka
public class KafkaDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaDemoApplication.class, args);
    }
}
