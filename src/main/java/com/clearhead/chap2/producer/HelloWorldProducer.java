package com.clearhead.chap2.producer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.Properties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class HelloWorldProducer {

  final static Logger log = LoggerFactory.getLogger(HelloWorldProducer.class);

  public static void main(String[] args) {

    if (args.length == 0) {
      System.err.println("Usage: HelloWorldProducer <message>");
      System.exit(1);
    }
    String message = args[0];    

    Properties kaProperties = new Properties();   //<1>
    kaProperties.put("bootstrap.servers",
                           "localhost:9092,localhost:9093,localhost:9094");   //<2>

    kaProperties.put(
        "key.serializer", "org.apache.kafka.common.serialization.StringSerializer");    //<3>
    kaProperties.put("value.serializer",
                           "org.apache.kafka.common.serialization.StringSerializer");

    try (Producer<String, String> producer = new KafkaProducer<>(kaProperties)) { //<4>

      ProducerRecord<String, String> producerRecord =
          new ProducerRecord<>("kinaction_helloworld", null, message);   //<5>

      producer.send(producerRecord, (metadata, exception) -> {
            if (exception != null) {
              exception.printStackTrace();
            } else {
              log.debug("{} sent successfully",message);
            }
      });

    }
  }
}


