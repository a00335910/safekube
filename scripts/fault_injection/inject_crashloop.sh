#!/bin/bash
# inject_crashloop.sh - Sets invalid command to trigger CrashLoopBackOff
# Usage: bash inject_crashloop.sh <service-name>

SERVICE=${1:-cartservice}
NAMESPACE="staging"

echo "[+] Injecting CrashLoopBackOff fault - adding invalid env var..."
kubectl set env deployment/$SERVICE -n $NAMESPACE SAFEKUBE_CRASH_INJECT="true"
kubectl patch deployment $SERVICE -n $NAMESPACE --type='json' -p='[{"op": "add", "path": "/spec/template/spec/containers/0/command", "value": ["/bin/sh", "-c", "exit 1"]}]'

echo "[+] Done. To restore: kubectl patch deployment $SERVICE -n $NAMESPACE --type='json' -p='[{\"op\": \"remove\", \"path\": \"/spec/template/spec/containers/0/command\"}]' && kubectl set env deployment/$SERVICE -n $NAMESPACE SAFEKUBE_CRASH_INJECT-"
