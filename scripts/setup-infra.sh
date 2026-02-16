#!/usr/bin/env bash
# ──────────────────────────────────────────────
#  docker-compose.yml for local development
#  Starts PostgreSQL + ZooKeeper
# ──────────────────────────────────────────────

cat > docker-compose.yml << 'EOF'
version: '3.8'
services:

  postgres:
    image: postgres:16-alpine
    environment:
      POSTGRES_DB: jobscheduler
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data
      - ./sql/schema.sql:/docker-entrypoint-initdb.d/01-schema.sql

  zookeeper:
    image: zookeeper:3.9
    ports:
      - "2181:2181"
    environment:
      ZOO_TICK_TIME: 2000

volumes:
  pgdata:
EOF

echo "Created docker-compose.yml"
echo "Run: docker-compose up -d"
