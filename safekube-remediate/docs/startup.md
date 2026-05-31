1. Docker (starts everything in the compose file)


docker compose up -d

This brings up Prometheus, Loki, Promtail, Grafana, and Postgres automatically.

2. The kind cluster (needs Docker running first)


kubectl cluster-info --context kind-safekube

If that shows an error, recreate it:


kind create cluster --name safekube --config k8s/kind-cluster.yaml
Then the demo:


streamlit run demo.py