# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Working rules

Do not change code or configuration unless you are explicitly told to.

## Purpose

Learning POCs for Kafka, following Manning's *Kafka in Action*. Code is grouped by book chapter (`com.clearhead.chapN`, split into `producer` / `consumer`). Java 21, Maven, plain `kafka-clients` (no Spring).

## Commands

```bash
# Cluster: always recreate with down -v then up. Stop/start does not reliably bring all containers up.
docker-compose down -v
docker-compose up -d
docker ps -a --filter "name=broker" --format "{{.Names}}: {{.Status}}"

# Create the topic (needed again after every down -v)
docker exec broker1 kafka-topics --create --bootstrap-server broker1:29092 \
  --topic kinaction_helloworld --partitions 3 --replication-factor 3

# Build
mvn clean package

# Run
mvn exec:java -Dexec.mainClass="com.clearhead.chap2.producer.HelloWorldProducer" -Dexec.args="'some message'"
mvn exec:java -Dexec.mainClass="com.clearhead.chap2.consumer.HelloWorldConsumer"
```

There are no tests or linter configured.

`mvn package` also builds `target/kafka-hello-world-1.0.0-SNAPSHOT-jar-with-dependencies.jar`, which has no main class in its manifest, so run it with `java -cp <jar> <class>`.

## Architecture

`docker-compose.yaml` runs Confluent 7.9.0 images: ZooKeeper (not KRaft), three brokers, Schema Registry (8081), ksqlDB server (8088) and a ksqlDB CLI container. The Java client version (`kafka.version` in `pom.xml`) is set separately from the broker image version.

Each broker has two listeners, and the right one depends on where the client runs:

| Client location | Bootstrap servers |
| --- | --- |
| Host (the Java apps) | `localhost:9092,localhost:9093,localhost:9094` |
| Inside the Docker network (`docker exec`, other services) | `broker1:29092`, `broker2:29093`, `broker3:29094` |

The apps are standalone `main` classes with connection settings and topic names hardcoded in `Properties`. The producer and consumer are linked only by the topic name, and use `String` serializers, so Schema Registry and ksqlDB are not used by the code yet.

The consumer sets `auto.offset.reset` to `earliest`, so when its group `kinaction_helloconsumer` has no committed offset (as on a fresh cluster) it reads everything already in the topic, and the producer can run first. Once offsets are committed, it resumes from them and the setting has no effect.
