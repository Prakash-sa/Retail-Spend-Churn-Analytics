#!/usr/bin/env bash
docker exec -it $(docker ps -qf "name=kafka") kafka-topics.sh --create --topic pos_txn --bootstrap-server localhost:9092 --partitions 6 --replication-factor 1
docker exec -it $(docker ps -qf "name=kafka") kafka-topics.sh --create --topic click_events --bootstrap-server localhost:9092 --partitions 6 --replication-factor 1
