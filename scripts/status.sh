#!/bin/bash

NAMESPACE="exercise1"

echo "📊 Exercise1 Kubernetes Status"
echo "=============================="

# Check if namespace exists
if ! kubectl get namespace $NAMESPACE &> /dev/null; then
    echo "❌ Namespace '$NAMESPACE' not found"
    echo "   Run ./scripts/deploy.sh to deploy the application"
    exit 1
fi

echo ""
echo "🏠 Namespace:"
kubectl get namespace $NAMESPACE

echo ""
echo "🚀 Deployments:"
kubectl get deployments -n $NAMESPACE -o wide

echo ""
echo "🐳 Pods:"
kubectl get pods -n $NAMESPACE -o wide

echo ""
echo "🌐 Services:"
kubectl get services -n $NAMESPACE -o wide

echo ""
echo "💾 Storage:"
kubectl get pvc -n $NAMESPACE

echo ""
echo "⚙️  ConfigMaps & Secrets:"
kubectl get configmaps,secrets -n $NAMESPACE

echo ""
echo "🔍 Pod Details:"
for pod in $(kubectl get pods -n $NAMESPACE -o jsonpath='{.items[*].metadata.name}'); do
    status=$(kubectl get pod $pod -n $NAMESPACE -o jsonpath='{.status.phase}')
    ready=$(kubectl get pod $pod -n $NAMESPACE -o jsonpath='{.status.containerStatuses[0].ready}')
    echo "  $pod: $status (ready: $ready)"
done

echo ""
echo "🌐 Service Endpoints:"
echo "  Application: http://localhost:30090/persons"
echo "  Port-forward: kubectl port-forward svc/exercise1-app-service 8090:8090 -n $NAMESPACE"

echo ""
echo "📝 Quick Commands:"
echo "  View app logs: kubectl logs -f deployment/exercise1-app -n $NAMESPACE"
echo "  View kafka logs: kubectl logs -f deployment/kafka -n $NAMESPACE"
echo "  View postgres logs: kubectl logs -f deployment/postgres -n $NAMESPACE"
echo "  Shell into app: kubectl exec -it deployment/exercise1-app -n $NAMESPACE -- bash"
