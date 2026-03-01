#!/bin/bash
# inject_dns_failure.sh - Scales CoreDNS to 0 to break cluster DNS
# Usage: bash inject_dns_failure.sh

NAMESPACE="kube-system"

echo "[+] Saving current CoreDNS replica count..."
ORIGINAL=$(kubectl get deployment coredns -n $NAMESPACE -o jsonpath='{.spec.replicas}')
echo "[+] Original replicas: $ORIGINAL"

echo "[+] Injecting DNS failure - scaling CoreDNS to 0..."
kubectl scale deployment coredns -n $NAMESPACE --replicas=0

echo "[+] Done. Cluster DNS is now broken."
echo "[+] To restore: kubectl scale deployment coredns -n $NAMESPACE --replicas=$ORIGINAL"
