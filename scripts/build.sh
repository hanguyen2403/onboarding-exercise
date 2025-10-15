#!/bin/bash
set -e

echo "🔨 Building Exercise1 Application"
echo "================================="

# Check if Maven is available
if ! command -v mvn &> /dev/null; then
    echo "❌ Maven is not installed or not in PATH"
    exit 1
fi

# Check if Docker is available
if ! command -v docker &> /dev/null; then
    echo "❌ Docker is not installed or not in PATH"
    exit 1
fi

echo "📦 Building JAR file..."
mvn clean package -DskipTests

# Check if JAR was created
if [ ! -f target/*.jar ]; then
    echo "❌ JAR file not found in target directory"
    exit 1
fi

echo "🐳 Building Docker image..."
docker build -t exercise1-app:latest -f docker/Dockerfile .

# Load image to cluster if available
if command -v kind &> /dev/null && kind get clusters 2>/dev/null | grep -q .; then
    echo "📦 Loading image to kind cluster..."
    kind load docker-image exercise1-app:latest
elif command -v minikube &> /dev/null && minikube status &> /dev/null; then
    echo "📦 Loading image to minikube..."
    minikube image load exercise1-app:latest
else
    echo "ℹ️  No local Kubernetes cluster detected (kind/minikube)"
fi

echo "✅ Build completed successfully!"
echo ""
echo "🎯 Next steps:"
echo "  Deploy to Kubernetes: ./scripts/deploy.sh"
echo "  Check status: ./scripts/status.sh"
