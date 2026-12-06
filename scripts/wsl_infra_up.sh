#!/usr/bin/env bash
set -euo pipefail

# 1. Configure & start PostgreSQL 17
sed -i "s/#listen_addresses = .*/listen_addresses = '*'/" /etc/postgresql/17/main/postgresql.conf
sed -i "s/max_connections = 100/max_connections = 200/" /etc/postgresql/17/main/postgresql.conf
sed -i "s/shared_buffers = 128MB/shared_buffers = 512MB/" /etc/postgresql/17/main/postgresql.conf
if ! grep -q "0.0.0.0/0 scram-sha-256" /etc/postgresql/17/main/pg_hba.conf; then
  echo "host all all 0.0.0.0/0 scram-sha-256" >> /etc/postgresql/17/main/pg_hba.conf
fi
pg_ctlcluster 17 main restart
su - postgres -c "psql -c \"CREATE USER ledger WITH PASSWORD 'ledger_secret' SUPERUSER;\"" 2>/dev/null || true
su - postgres -c "psql -c \"CREATE DATABASE ledgerpulse OWNER ledger;\"" 2>/dev/null || true

# 2. Start Redis
redis-server --daemonize yes --save "" --appendonly no --protected-mode no
redis-cli ping

# 3. Install & start Kafka 3.9.0 (KRaft)
if [ ! -d /opt/kafka ]; then
  apt-get install -y -qq openjdk-21-jre-headless
  curl -fsSL https://archive.apache.org/dist/kafka/3.9.0/kafka_2.13-3.9.0.tgz -o /tmp/kafka.tgz
  mkdir -p /opt/kafka && tar -xzf /tmp/kafka.tgz -C /opt/kafka --strip-components=1
  rm -f /tmp/kafka.tgz
fi

sed -i 's|^listeners=.*|listeners=PLAINTEXT://0.0.0.0:19092,CONTROLLER://0.0.0.0:9093|' /opt/kafka/config/kraft/server.properties
sed -i 's|^advertised.listeners=.*|advertised.listeners=PLAINTEXT://localhost:19092,CONTROLLER://localhost:9093|' /opt/kafka/config/kraft/server.properties
sed -i 's|^num.partitions=.*|num.partitions=12|' /opt/kafka/config/kraft/server.properties
sed -i 's|^log.dirs=.*|log.dirs=/var/lib/kafka-logs|' /opt/kafka/config/kraft/server.properties
mkdir -p /var/lib/kafka-logs

if [ ! -f /var/lib/kafka-logs/meta.properties ]; then
  CLUSTER_ID=$(/opt/kafka/bin/kafka-storage.sh random-uuid)
  /opt/kafka/bin/kafka-storage.sh format -t "$CLUSTER_ID" -c /opt/kafka/config/kraft/server.properties
fi

if ! pgrep -f "kafka.Kafka" >/dev/null 2>&1; then
  export KAFKA_OPTS="-Djava.net.preferIPv4Stack=true"
  nohup /opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/kraft/server.properties > /var/log/kafka.log 2>&1 &
  sleep 4
fi

pg_isready -h localhost -p 5432
echo "WSL_INFRA_READY"
