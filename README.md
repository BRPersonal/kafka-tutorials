# kafka-tutorials

pocs for learning kafka - main source: Kafka In Action book from Manning

> **Note on topic creation:** creating a topic is optional here. `docker-compose.yaml` does not turn off
> auto-creation, so a topic will be created dynamically, the first time it is used. But the catch is an auto-created topic gets the broker
> defaults (1 partition, 1 replica), so it is unavailable whenever the broker holding it is down.
> To try out partitions and replication, create the topic yourself before using it:
>
> ```bash
> docker exec broker1 kafka-topics --create --bootstrap-server broker1:29092 \
>   --topic <topic-name> --partitions 3 --replication-factor 3
> ```
>
> With more than one partition, ordering is only guaranteed within a partition.
> Topics are lost on `down -v`, so create them again after that.

go to project folder and execute these commands

## STEP-1

-v option removes volumes. U will lose topics,offsets etc.
You can drop the option if you dont want to loose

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

## Testing Kafka Connect

Kafka Connect is part of Apache Kafka. Apache Kafka also ships simple file source
and sink connectors that we can use for learning. They are examples, not meant for
production. Since Kafka 3.2 they are not on the classpath by default, so `plugin.path`
must point to them. For other systems (databases, object stores etc.) we add connector
plugins from elsewhere, for example Debezium, Confluent Hub or other vendors. Check
the licence of each one.

## Testing File-to-File sync

### Create the topic

```bash
docker exec broker1 kafka-topics \
  --create \
  --bootstrap-server broker1:29092 \
  --topic kinaction_alert_connect \
  --partitions 3 \
  --replication-factor 3
```

### Configuration files

`connect-standalone-file.properties` (worker settings)

```properties
bootstrap.servers=broker1:29092,broker2:29093,broker3:29094
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.storage.StringConverter
offset.storage.file.filename=/tmp/connect.offsets
offset.flush.interval.ms=1000
plugin.path=/usr/share/filestream-connectors
```

`alert-source.properties` (connector settings)

```properties
name=alert-source
connector.class=org.apache.kafka.connect.file.FileStreamSourceConnector
tasks.max=1
file=/data/alert.txt
topic=kinaction_alert_connect
```

Create sample Input file

```bash
mkdir -p connect-data
printf 'First alert\nSecond alert\n' >> connect-data/alert.txt
```

### Start the connector

Make sure the brokers are running first.

```bash
docker-compose -f docker-compose-connect-file.yaml up -d
```

Both compose files are in the same folder, so Compose gives them the same project
name and network, and `connect-file` can reach `broker1:29092`. Compose may warn about
orphan containers (the brokers etc.).Ignore them. Do not add `--remove-orphans`, it removes them.

Note on docker-compose-connect-file.yaml\
The bind mount makes the host’s connect-data/alert.txt visible to Connect as /data/alert.txt;
without it, Connect cannot read the file you edit.

### Verify

```bash
docker exec broker1 kafka-console-consumer \
  --bootstrap-server broker1:29092 \
  --topic kinaction_alert_connect \
  --from-beginning
```

Add a line to the file while the consumer is running and it should show up.
A line is sent only once it ends with a newline.

```bash
echo 'Third alert' >> connect-data/alert.txt
```

### Stop the connector

Do this before taking down the brokers.

```bash
docker-compose -f docker-compose-connect-file.yaml down -v
```

The read position is kept in `/tmp` inside the container, so after `down` and `up`
the whole file is sent again.

Let us add sink connector as well
alert-sink.properties

```properties
name=alert-sink
connector.class=org.apache.kafka.connect.file.FileStreamSinkConnector
tasks.max=1
file=/data/alert-sink.txt
topics=kinaction_alert_connect
```

Note that A source connector writes to one topic, while a sink can read from several topics, 
so the two files use different keys.

In docker-compose-connect-file.yaml add 3rd argument to Connector
passing the sink properties file. This tells connector to 
read from the topic and write to target

If you are running sink connector, then there is no need to start consumer to
check the topic messages. They all will automatically appear in sink text file

## Testing Database-to-File sync

A JDBC source connector reads the `invoices` table of a SQLite database into a topic,
and a file sink connector writes that topic to `connect-data/invoices.txt`.
Make sure the brokers are running first.

### Create the topic

```bash
docker exec broker1 kafka-topics \
  --create \
  --bootstrap-server broker1:29092 \
  --topic kinaction-test-sqlite-jdbc-invoices \
  --partitions 3 \
  --replication-factor 3
```

### Create the sample database

`connect-data/` is not in Git, so create the database if you don't have it.

```bash
mkdir -p connect-data
sqlite3 connect-data/kafkatest.db <<'SQL'
CREATE TABLE IF NOT EXISTS invoices(
   id INT PRIMARY KEY     NOT NULL,
   title          TEXT    NOT NULL,
   details        CHAR(50),
   billedamt      REAL,
   modified       TIMESTAMP DEFAULT (STRFTIME('%s', 'now')) NOT NULL
);
INSERT OR IGNORE INTO invoices(id,title,details,billedamt) VALUES (1,'book','Franz Kafka',500.0);
SQL
```

### Configuration files

`connect-standalone-db.properties` (worker settings)

```properties
bootstrap.servers=broker1:29092,broker2:29093,broker3:29094
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.storage.StringConverter
offset.storage.file.filename=/tmp/connect.offsets
offset.flush.interval.ms=1000
plugin.path=/usr/share/filestream-connectors,/usr/share/confluent-hub-components
```

`kafkatest-sqlite.properties` (source connector settings)

```properties
name=kinaction-test-source-sqlite-jdbc-invoice
connector.class=io.confluent.connect.jdbc.JdbcSourceConnector
tasks.max=1
connection.url=jdbc:sqlite:/data/kafkatest.db
mode=incrementing
incrementing.column.name=id
topic.prefix=kinaction-test-sqlite-jdbc-
table.whitelist=invoices
```

The topic name is `topic.prefix` followed by the table name.

`invoice-sink.properties` (sink connector settings)

```properties
name=invoice-file-sink
connector.class=org.apache.kafka.connect.file.FileStreamSinkConnector
tasks.max=1
topics=kinaction-test-sqlite-jdbc-invoices
file=/data/invoices.txt
```

### Start the connector

```bash
docker-compose -f docker-compose-connect-db.yaml up -d
```

The first start needs internet access: it downloads the JDBC connector plugin
(Confluent Community License) into `connect-plugins/`. Later starts reuse it.

`plugin.path` needs both folders: one for the file sink and one for the downloaded
JDBC connector.

### Verify

```bash
cat connect-data/invoices.txt
```

There should be a line starting with `Struct{id=1,title=book,`. Add a row and it should
show up in the file within a few seconds.

```bash
sqlite3 connect-data/kafkatest.db \
  "INSERT INTO invoices(id,title,details,billedamt) VALUES (2,'pen','blue ink',20.0);"
```

`mode=incrementing` picks up only rows with a higher `id`. Updates and deletes are
not picked up.

### Known bug: wrong `modified` dates

The `modified` column shows 1970 dates in `invoices.txt`, for example
`modified=1970-01-21 19:40:00.646`. The database stores epoch seconds, but they are read
as milliseconds. The other columns are correct, and `mode=incrementing` does not use
`modified`. Do not use `mode=timestamp` on this column until this is fixed.

Possible fix (not tried): select `modified * 1000` through a custom `query` in
`kafkatest-sqlite.properties`.

### Stop the connector

Do this before taking down the brokers.

```bash
docker-compose -f docker-compose-connect-db.yaml down -v
```

The read position is kept in `/tmp` inside the container, so after `down` and `up`
all rows are sent again.
