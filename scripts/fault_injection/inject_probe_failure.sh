#!/bin/bash
# inject_probe_failure.sh - Changes readiness probe to invalid path
# Usage: bash inject_probe_failure.sh <service-name>

SERVICE=${1:-cartservice}
NAMESPACE="staging"

echo "[+] Injecting readiness probe failure - setting probe path to /nonexistent..."
kubectl patch deployment $SERVICE -n $NAMESPACE --type='json' -p='[{"op": "replace", "path": "/spec/template/spec/containers/0/readinessProbe", "value": {"httpGet": {"path": "/nonexistent", "port": 8080}, "initialDelaySeconds": 5, "periodSeconds": 5}}]'

echo "[+] Done. Pod will stay Running but fail readiness checks."
echo "[+] To restore: redeploy the service or manually fix the probe path."
