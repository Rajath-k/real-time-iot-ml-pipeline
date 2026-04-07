docker exec -it kafka kafka-topics.sh \
--create \
--topic sensor-data \
--bootstrap-server kafka:9092