#!/bin/bash
# inject_image_pull.sh - Sets invalid image tag to trigger ImagePullBackOff
# Usage: bash inject_image_pull.sh <service-name>

SERVICE=${1:-cartservice}
NAMESPACE="staging"

echo "[+] Saving original image for $SERVICE..."
ORIGINAL_IMAGE=$(kubectl get deployment $SERVICE -n $NAMESPACE -o jsonpath='{.spec.template.spec.containers[0].image}')
echo "[+] Original image: $ORIGINAL_IMAGE"

echo "[+] Injecting ImagePullBackOff fault - setting image to nonexistent tag..."
kubectl set image deployment/$SERVICE -n $NAMESPACE $SERVICE=$ORIGINAL_IMAGE-v999.99.99

echo "[+] Done. To restore: kubectl set image deployment/$SERVICE -n $NAMESPACE $SERVICE=$ORIGINAL_IMAGE"
