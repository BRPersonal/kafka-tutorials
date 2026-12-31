# kafka-tutorials

pocs for learning kafka - main source Kafka In Action book from Manning

go to project folder and execute these commands

## STEP-1

```bash
docker-compose down -v
docker-compose up -d
```

(follow this every time: down and then up. start/stop is giving issues in getting all containers up and running at the same time)

## STEP-2

verify if brokers are running

```bash
docker ps -a --filter "name=broker" --format "{{.Names}}: {{.Status}}"
```

## STEP-3

create the topic

```bash
docker exec broker1 kafka-topics \
  --create \
  --bootstrap-server broker1:29092 \
  --topic kinaction_helloworld \
  --partitions 3 \
  --replication-factor 3
```

Note: This code sets `auto.offset.reset` to `earliest`, so you can run the producer first. Without that setting, you need to run the consumer first, because a new consumer group only picks up messages sent after it has joined.

This behaviour applies only when your consumer group has no committed offset yet. On startup, the consumer asks where its group (kinaction_helloconsumer) left off in each partition:

- A committed offset exists: it resumes from there, so it does receive messages sent while it was down.
- No committed offset exists: "auto.offset.reset" property decides. If you haven't set it, it defaults to latest, which means only messages that arrive from then on.

when you run `docker-compose down -v` each time, the committed offsets are deleted along with the topic. Every fresh cluster therefore falls into the second case.

Try this sequence instead

1. Start the consumer on your running cluster and let it run for a few seconds.
2. Stop it with Ctrl+C.
3. Run the producer with a message.
4. Start the consumer again. It should print the message you sent while it was stopped.

If you want a new consumer group to read everything already in the topic, the setting is:

```java
kaProperties.put("auto.offset.reset", "earliest");
```

But this has no effect once the group has a committed offset.

## STEP-4

Run Producer and Consumer in separate terminals

```bash
mvn clean package
mvn exec:java -Dexec.mainClass="com.clearhead.chap2.producer.HelloWorldProducer" -Dexec.args="'Jai ShriMan Narayana'"
mvn exec:java -Dexec.mainClass="com.clearhead.chap2.consumer.HelloWorldConsumer"
```

## Take down the containers

```bash
docker-compose down -v
```

## chapter-3 notes

We use Apache Avro and confluent avro serializer/deserializer in this demo
which enables us to send and receive json compliant to
a schema

create the topic

```bash
docker exec broker1 kafka-topics \
  --create \
  --bootstrap-server broker1:29092 \
  --topic kinaction_schematest \
  --partitions 3 \
  --replication-factor 3
```

Run Producer and Consumer in separate terminals

```bash
mvn clean package
mvn exec:java -Dexec.mainClass="com.clearhead.chap3.producer.HelloWorldProducer" -Dexec.args="'Check this out' minor"
mvn exec:java -Dexec.mainClass="com.clearhead.chap3.consumer.HelloWorldConsumer"
```
