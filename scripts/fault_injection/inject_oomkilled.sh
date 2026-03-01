#!/bin/bash
# inject_oomkilled.sh - Patches memory limit to 32Mi to trigger OOMKilled
# Usage: bash inject_oomkilled.sh <service-name>

SERVICE=${1:-cartservice}
NAMESPACE="staging"

echo "[+] Saving original memory limit for $SERVICE..."
ORIGINAL=$(kubectl get deployment $SERVICE -n $NAMESPACE -o jsonpath='{.spec.template.spec.containers[0].resources.limits.memory}')
echo "[+] Original memory limit: $ORIGINAL"

echo "[+] Injecting OOMKilled fault - setting memory limit to 32Mi..."
kubectl patch deployment $SERVICE -n $NAMESPACE --type='json' -p='[{"op": "replace", "path": "/spec/template/spec/containers/0/resources/limits/memory", "value": "32Mi"}]'

echo "[+] Done. To restore: kubectl patch deployment $SERVICE -n $NAMESPACE --type='json' -p='[{\"op\": \"replace\", \"path\": \"/spec/template/spec/containers/0/resources/limits/memory\", \"value\": \"$ORIGINAL\"}]'"
