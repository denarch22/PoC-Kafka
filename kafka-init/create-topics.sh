#!/bin/bash
set -e
echo "Creando tópico 'events' si no existe..."
kafka-topics --create \
  --if-not-exists \
  --topic events \
  --bootstrap-server kafka:9092 \
  --partitions 1 \
  --replication-factor 1
echo "Tópico 'events' listo."
