package com.clearhead.chap2.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class HelloWorldConsumer {

  final static Logger log = LoggerFactory.getLogger(HelloWorldConsumer.class);

  private volatile boolean keepConsuming = true;
  private final CountDownLatch closed = new CountDownLatch(1);

  public static void main(String[] args) {
    Properties kaProperties = new Properties();  //<1>
    kaProperties.put("bootstrap.servers",
              "localhost:9092,localhost:9093,localhost:9094");

    kaProperties.put("group.id", "kinaction_helloconsumer");

    /// we want a new consumer group to read everything already in the topic
    /// this has no effect once the group has a committed offset
    kaProperties.put("auto.offset.reset", "earliest");

    kaProperties.put("enable.auto.commit", "true");
    kaProperties.put("auto.commit.interval.ms", "1000");
    kaProperties.put("key.deserializer",
              "org.apache.kafka.common.serialization.StringDeserializer");
    kaProperties.put("value.deserializer",
              "org.apache.kafka.common.serialization.StringDeserializer");

    HelloWorldConsumer helloWorldConsumer = new HelloWorldConsumer();
    Runtime.getRuntime().addShutdownHook(new Thread(helloWorldConsumer::shutdown));
    helloWorldConsumer.consume(kaProperties);
    
  }

  private void consume(Properties kaProperties) {
    try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(kaProperties)) {
      consumer.subscribe(List.of("kinaction_helloworld"));  //<2>

      while (keepConsuming) {
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));  //<3>
        for (ConsumerRecord<String, String> record : records) {   //<4>
          log.info("kinaction_info offset = {}, kinaction_value = {}",
                   record.offset(), record.value());
        }
      }
      
    }
    finally {
      closed.countDown(); //runs after consumer has closed
    }
  }

  private void shutdown() {
    keepConsuming = false;
    try {
      if (closed.await(5, TimeUnit.SECONDS)) {
        log.info("Shut down complete");
      } else {
        log.warn("Consumer did not close within 5 seconds");
      }   
      
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }    
  }
}

