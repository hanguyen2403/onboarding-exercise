#!/bin/bash
set -e

NAMESPACE="exercise1"

echo "🧹 Cleaning up Exercise1 from Kubernetes"
echo "========================================"

# Delete in reverse order
echo "🗑️ Deleting Application..."
kubectl delete -f k8s/separate/06-app.yaml --ignore-not-found=true

echo "🗑️ Deleting App Configuration..."
kubectl delete -f k8s/separate/05-app-config.yaml --ignore-not-found=true

echo "🗑️ Deleting Kafka..."
kubectl delete -f k8s/separate/04-kafka.yaml --ignore-not-found=true

echo "🗑️ Deleting Zookeeper..."
kubectl delete -f k8s/separate/03-zookeeper.yaml --ignore-not-found=true

echo "🗑️ Deleting PostgreSQL..."
kubectl delete -f k8s/separate/02-postgres.yaml --ignore-not-found=true

echo "🗑️ Deleting Namespace..."
kubectl delete -f k8s/separate/01-namespace.yaml --ignore-not-found=true

echo "✅ Cleanup completed!"
