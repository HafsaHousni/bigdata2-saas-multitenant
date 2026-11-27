# Jalon 1 (Parties 1 a 3)

Versions : Spark 3.5.3, Kafka 3.9.1, hadoop-aws 3.3.4.
Copier producer.py et restaurants.json (fournis avec le projet) dans data/.

## Partie 1
    docker compose up -d --build
    docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic orders --partitions 3 --replication-factor 1
    docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders
    docker compose exec mc mc alias set local http://minio:9000 minioadmin minioadmin
    docker compose exec mc mc mb local/lake
    docker compose exec jupyter python3 scripts/partie1.py

Interfaces : Spark http://localhost:8080 - Driver http://localhost:4040
MinIO http://localhost:9001 (minioadmin / minioadmin) - Jupyter http://localhost:8888 (jeton : emsi)

## Parties 2 et 3
    docker compose exec -w /work/data jupyter python3 producer.py --mode file --n 50000
    docker compose exec mc mc cp /data/orders_history.jsonl /data/restaurants.json local/lake/bronze/history/
    docker compose exec jupyter python3 scripts/partie2.py
    docker compose exec jupyter python3 scripts/partie3.py
    docker compose exec mc mc ls --recursive local/lake/

Lancer un seul script a la fois (chaque application reserve tous les coeurs).

## Partie 4 (mode Kafka, depuis le conteneur)
    docker compose exec -w /work/data jupyter python3 producer.py --mode kafka --rate 20 --bootstrap kafka:9092
