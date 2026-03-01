#!/bin/bash
# restore_all.sh - Restores the Online Boutique to clean state
# Usage: bash restore_all.sh

NAMESPACE="staging"

echo "[+] Restoring CoreDNS..."
kubectl scale deployment coredns -n kube-system --replicas=2

echo "[+] Redeploying Online Boutique to clean state..."
kubectl delete -n $NAMESPACE -f https://raw.githubusercontent.com/GoogleCloudPlatform/microservices-demo/main/release/kubernetes-manifests.yaml
sleep 5
kubectl apply -n $NAMESPACE -f https://raw.githubusercontent.com/GoogleCloudPlatform/microservices-demo/main/release/kubernetes-manifests.yaml

echo "[+] Waiting for all pods to be ready..."
kubectl wait --for=condition=ready pod --all -n $NAMESPACE --timeout=300s

echo "[+] Restoration complete."
