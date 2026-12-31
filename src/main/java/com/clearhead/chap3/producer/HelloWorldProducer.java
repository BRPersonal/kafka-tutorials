package com.clearhead.chap3.producer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import com.clearhead.chap3.Alert;
import com.clearhead.chap3.AlertStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Arrays;
import java.util.Properties;

public class HelloWorldProducer {

  static final Logger log = LoggerFactory.getLogger(HelloWorldProducer.class);

  private static AlertStatus toStatus(String s) {
    for (AlertStatus status : AlertStatus.values()) {
      if (status.name().equalsIgnoreCase(s)) {
        return status;
      }
    }
    throw new IllegalArgumentException(
        "Unknown severity '" + s + "', expected one of " + Arrays.toString(AlertStatus.values()));
  }

  public static void main(String[] args) {

    if (args.length < 2) {
      System.err.println("Usage: HelloWorldProducer <alert-message> <severity>");
      System.exit(1);
    }

    String message = args[0];
    AlertStatus status = toStatus(args[1]);

    Properties kaProperties = new Properties();
    kaProperties.put("bootstrap.servers",
                           "localhost:9092,localhost:9093,localhost:9094");
    kaProperties.put("key.serializer",
                           "org.apache.kafka.common.serialization.LongSerializer");
    kaProperties.put("value.serializer",
                           "io.confluent.kafka.serializers.KafkaAvroSerializer");
    kaProperties.put("schema.registry.url", "http://localhost:8081");

    try (Producer<Long, Alert> producer = new KafkaProducer<>(kaProperties)) {
      Alert alert = new Alert(12345L, Instant.now().toEpochMilli(), message,status);

      ProducerRecord<Long, Alert> producerRecord =
          new ProducerRecord<>("kinaction_schematest",
                               alert.getSensorId(),
                               alert); //<4>
      log.info("kinaction_info Alert -> {}", alert);
      producer.send(producerRecord, (metadata, exception) -> {
        if (exception != null) {
          exception.printStackTrace();
        } else {
          log.debug("Alert -> {} sent successfully", alert);
        }
      });
    }
  }
}
