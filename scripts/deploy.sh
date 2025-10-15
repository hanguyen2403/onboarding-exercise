#!/bin/bash
set -e

NAMESPACE="exercise1"

echo "🧹 Cleaning up Exercise1 from Kubernetes"
echo "========================================"

# Check if namespace exists
if ! kubectl get namespace $NAMESPACE &> /dev/null; then
    echo "ℹ️  Namespace '$NAMESPACE' not found - nothing to cleanup"
    exit 0
fi

echo "⚠️  This will delete all resources in namespace '$NAMESPACE'"
read -p "Are you sure? (y/N): " -n 1 -r
echo
if [[ ! $REPLY =~ ^[Yy]$ ]]; then
    echo "❌ Cleanup cancelled"
    exit 0
fi

echo "🗑️  Deleting Application..."
kubectl delete -f k8s/06-app.yaml --ignore-not-found=true

echo "🗑️  Deleting Application Configuration..."
kubectl delete -f k8s/05-app-config.yaml --ignore-not-found=true

echo "🗑️  Deleting Kafka..."
kubectl delete -f k8s/04-kafka.yaml --ignore-not-found=true

echo "🗑️  Deleting Zookeeper..."
kubectl delete -f k8s/03-zookeeper.yaml --ignore-not-found=true

echo "🗑️  Deleting PostgreSQL..."
kubectl delete -f k8s/02-postgres.yaml --ignore-not-found=true

echo "🗑️  Deleting Namespace..."
kubectl delete -f k8s/01-namespace.yaml --ignore-not-found=true

echo "⏳ Waiting for namespace to be fully deleted..."
kubectl wait --for=delete namespace/$NAMESPACE --timeout=60s 2>/dev/null || true

echo "✅ Cleanup completed!"
echo ""
echo "🎯 Next steps:"
echo "  Deploy again: ./scripts/deploy.sh"
echo "  Build new image: ./scripts/build.sh"
