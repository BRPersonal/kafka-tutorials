# kafka-tutorials
pocs for learning kafka - main source Kafka In Action book from Manning

go to project folder and execute these commands
$ docker-compose down -v  (STEP-1)
$ docker-compose up -d (follow this every time down and then up start stop is giving issues in getting all containers up and running at the same time)

verify if brokers are running (STEP-2)
$ docker ps -a --filter "name=broker" --format "{{.Names}}: {{.Status}}"

create the topic (STEP-3)
docker exec broker1 kafka-topics \
  --create \
  --bootstrap-server broker1:29092\
  --topic kinaction_helloworld \
  --partitions 3 \
  --replication-factor 3

Note: run the consumer first before running the producer because consumer will
only pick messages after it has come live

(STEP-4)
$ mvn clean package
$ mvn exec:java -Dexec.mainClass="com.clearhead.chap2.consumer.HelloWorldConsumer"
$ mvn exec:java -Dexec.mainClass="com.clearhead.chap2.producer.HelloWorldProducer" -Dexec.args="'Jai ShriMan Narayana'"

take down the containers
$ docker-compose down -v
