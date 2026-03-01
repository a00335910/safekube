"""Prepares training data for the SetFit classifier.

Generates labeled examples from real incident patterns.
Each example is a concatenation of: event_types + log_lines + pod_status_reason + termination_reason
This matches the input format the classifier will receive in production.
"""

import json
import os

# 8 incident types with realistic K8s signal patterns
# Each example simulates what the Incident Builder would produce
TRAINING_DATA = [
    # ── OOMKILLED ──
    {
        "text": "event_types: Killing, OOMKilling, Unhealthy | log_lines: runtime: out of memory, fatal error: runtime: out of memory, goroutine 1 [running], signal: killed | pod_status_reason: OOMKilled | termination_reason: OOMKilled",
        "label": "OOMKILLED",
    },
    {
        "text": "event_types: Killing, BackOff | log_lines: java.lang.OutOfMemoryError: Java heap space, Exception in thread main, Terminating due to java.lang.OutOfMemoryError | pod_status_reason: CrashLoopBackOff | termination_reason: OOMKilled",
        "label": "OOMKILLED",
    },
    {
        "text": "event_types: Killing, Unhealthy | log_lines: FATAL ERROR: CALL_AND_RETRY_LAST Allocation failed - JavaScript heap out of memory, Killed process 1 | pod_status_reason: OOMKilled | termination_reason: OOMKilled",
        "label": "OOMKILLED",
    },
    {
        "text": "event_types: Killing | log_lines: memory cgroup out of memory: Killed process, oom-kill:constraint=CONSTRAINT_MEMCG, OOM killer terminated this process | pod_status_reason: CrashLoopBackOff | termination_reason: OOMKilled",
        "label": "OOMKILLED",
    },
    {
        "text": "event_types: BackOff, Killing | log_lines: container memory usage exceeds limit, memory limit reached for container server, process killed due to memory pressure | pod_status_reason: OOMKilled | termination_reason: OOMKilled",
        "label": "OOMKILLED",
    },
    {
        "text": "event_types: Unhealthy, Killing | log_lines: Cannot allocate memory, malloc failed, out of memory allocating request, fatal: morestack on g0 | pod_status_reason: CrashLoopBackOff | termination_reason: OOMKilled",
        "label": "OOMKILLED",
    },
    {
        "text": "event_types: Killing, Unhealthy, BackOff | log_lines: Memory usage 512Mi exceeds limit 256Mi, container exceeded memory limit, cgroup memory limit reached | pod_status_reason: OOMKilled | termination_reason: OOMKilled",
        "label": "OOMKILLED",
    },
    {
        "text": "event_types: BackOff, Killing | log_lines: python3: MemoryError, Traceback killed by signal 9 SIGKILL, worker process exiting due to memory | pod_status_reason: OOMKilled | termination_reason: OOMKilled",
        "label": "OOMKILLED",
    },

    # ── CRASHLOOP_BACKOFF ──
    {
        "text": "event_types: BackOff, Started, Pulled | log_lines: Error: could not load configuration, panic: runtime error: invalid memory address, container exited with code 1 | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "CRASHLOOP_BACKOFF",
    },
    {
        "text": "event_types: BackOff, Started | log_lines: FileNotFoundError: No such file or directory: /etc/config/app.yaml, Traceback most recent call last, sys.exit(1) | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "CRASHLOOP_BACKOFF",
    },
    {
        "text": "event_types: BackOff, Started, Killing | log_lines: Error: missing required environment variable DATABASE_URL, Application startup failed, exit status 1 | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "CRASHLOOP_BACKOFF",
    },
    {
        "text": "event_types: BackOff, Pulled, Started | log_lines: standard_init_linux.go: exec user process caused: exec format error, container cannot start, back-off restarting failed container | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "CRASHLOOP_BACKOFF",
    },
    {
        "text": "event_types: BackOff, Started | log_lines: ModuleNotFoundError: No module named flask, ImportError: cannot import name app, Process exited with status 1 | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "CRASHLOOP_BACKOFF",
    },
    {
        "text": "event_types: BackOff, Started, Pulled | log_lines: Error loading shared library, symbol lookup error: undefined symbol, ld.so cannot load library | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "CRASHLOOP_BACKOFF",
    },
    {
        "text": "event_types: BackOff, Started | log_lines: failed to connect to database on startup, connection refused to postgres:5432, initialization error | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "CRASHLOOP_BACKOFF",
    },
    {
        "text": "event_types: BackOff, Started, Created | log_lines: permission denied: /app/data, cannot write to readonly filesystem, EACCES operation not permitted | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "CRASHLOOP_BACKOFF",
    },

    # ── IMAGE_PULL_BACKOFF ──
    {
        "text": "event_types: Failed, BackOff | log_lines: | pod_status_reason: ImagePullBackOff | termination_reason: None",
        "label": "IMAGE_PULL_BACKOFF",
    },
    {
        "text": "event_types: Failed, BackOff | log_lines: rpc error: code = NotFound desc = failed to pull image: manifest unknown | pod_status_reason: ErrImagePull | termination_reason: None",
        "label": "IMAGE_PULL_BACKOFF",
    },
    {
        "text": "event_types: Failed | log_lines: Error response from daemon: manifest for nginx:v999 not found | pod_status_reason: ImagePullBackOff | termination_reason: None",
        "label": "IMAGE_PULL_BACKOFF",
    },
    {
        "text": "event_types: Failed, BackOff | log_lines: unauthorized: authentication required, failed to authorize: failed to fetch anonymous token | pod_status_reason: ErrImagePull | termination_reason: None",
        "label": "IMAGE_PULL_BACKOFF",
    },
    {
        "text": "event_types: Failed | log_lines: Error: ErrImagePull, Back-off pulling image, failed to pull and unpack image | pod_status_reason: ImagePullBackOff | termination_reason: None",
        "label": "IMAGE_PULL_BACKOFF",
    },
    {
        "text": "event_types: Failed, BackOff | log_lines: dial tcp: lookup registry.example.com: no such host, image pull failed for registry.example.com/app:latest | pod_status_reason: ImagePullBackOff | termination_reason: None",
        "label": "IMAGE_PULL_BACKOFF",
    },
    {
        "text": "event_types: Failed, BackOff | log_lines: 403 Forbidden pulling image from gcr.io, failed to resolve reference, image not found in repository | pod_status_reason: ErrImagePull | termination_reason: None",
        "label": "IMAGE_PULL_BACKOFF",
    },
    {
        "text": "event_types: Failed | log_lines: context deadline exceeded attempting image pull, timeout pulling image, network timeout during pull | pod_status_reason: ImagePullBackOff | termination_reason: None",
        "label": "IMAGE_PULL_BACKOFF",
    },

    # ── READINESS_PROBE_FAIL ──
    {
        "text": "event_types: Unhealthy | log_lines: Readiness probe failed: HTTP probe failed with statuscode 503, Service Unavailable | pod_status_reason: None | termination_reason: None",
        "label": "READINESS_PROBE_FAIL",
    },
    {
        "text": "event_types: Unhealthy | log_lines: Readiness probe failed: connection refused, dial tcp 10.244.0.5:8080: connect: connection refused | pod_status_reason: None | termination_reason: None",
        "label": "READINESS_PROBE_FAIL",
    },
    {
        "text": "event_types: Unhealthy | log_lines: Readiness probe failed: timeout: health rpc did not complete within 1s, context deadline exceeded | pod_status_reason: None | termination_reason: None",
        "label": "READINESS_PROBE_FAIL",
    },
    {
        "text": "event_types: Unhealthy | log_lines: Readiness probe failed: HTTP probe failed with statuscode 404, endpoint /healthz not found | pod_status_reason: None | termination_reason: None",
        "label": "READINESS_PROBE_FAIL",
    },
    {
        "text": "event_types: Unhealthy | log_lines: Readiness probe failed: Get http://10.244.0.8:8080/ready: net/http: request canceled, health check timeout | pod_status_reason: None | termination_reason: None",
        "label": "READINESS_PROBE_FAIL",
    },
    {
        "text": "event_types: Unhealthy | log_lines: Readiness probe failed: OCI runtime exec failed, command /bin/grpc_health_probe returned error | pod_status_reason: None | termination_reason: None",
        "label": "READINESS_PROBE_FAIL",
    },
    {
        "text": "event_types: Unhealthy | log_lines: Readiness probe failed: HTTP probe failed 500 Internal Server Error, application not ready, initializing | pod_status_reason: None | termination_reason: None",
        "label": "READINESS_PROBE_FAIL",
    },
    {
        "text": "event_types: Unhealthy | log_lines: Readiness probe failed: tcp connect failed on port 3000, ECONNREFUSED, service not listening | pod_status_reason: None | termination_reason: None",
        "label": "READINESS_PROBE_FAIL",
    },

    # ── LIVENESS_PROBE_FAIL ──
    {
        "text": "event_types: Unhealthy, Killing | log_lines: Liveness probe failed: HTTP probe failed with statuscode 503, container will be restarted | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "LIVENESS_PROBE_FAIL",
    },
    {
        "text": "event_types: Unhealthy, Killing | log_lines: Liveness probe failed: connection refused, Container liveness probe failed, restarting container | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "LIVENESS_PROBE_FAIL",
    },
    {
        "text": "event_types: Unhealthy, Killing | log_lines: Liveness probe failed: timeout exceeded, health endpoint did not respond within deadline | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "LIVENESS_PROBE_FAIL",
    },
    {
        "text": "event_types: Unhealthy, Killing | log_lines: Liveness probe failed: command /healthcheck exited with 1, process appears hung, restarting | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "LIVENESS_PROBE_FAIL",
    },
    {
        "text": "event_types: Unhealthy, Killing | log_lines: Liveness probe failed: HTTP probe failed 500, application deadlocked, killing container | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "LIVENESS_PROBE_FAIL",
    },
    {
        "text": "event_types: Unhealthy, Killing | log_lines: Liveness probe failed: Get http://10.244.1.3:8080/healthz timed out, container killed | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "LIVENESS_PROBE_FAIL",
    },
    {
        "text": "event_types: Unhealthy, Killing | log_lines: Liveness probe failed: rpc error code DeadlineExceeded, gRPC health check failed, restarting | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "LIVENESS_PROBE_FAIL",
    },
    {
        "text": "event_types: Unhealthy, Killing | log_lines: Liveness probe failed: dial tcp timeout, container not responding on expected port | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "LIVENESS_PROBE_FAIL",
    },

    # ── DNS_FAILURE ──
    {
        "text": "event_types: Unhealthy, BackOff | log_lines: dial tcp: lookup productcatalogservice: no such host, DNS resolution failed, could not resolve hostname | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "DNS_FAILURE",
    },
    {
        "text": "event_types: Unhealthy | log_lines: getaddrinfo ENOTFOUND cartservice, dns lookup failed, name resolution temporarily unavailable | pod_status_reason: None | termination_reason: None",
        "label": "DNS_FAILURE",
    },
    {
        "text": "event_types: BackOff | log_lines: could not resolve DNS name for service, dns: server misbehaving, lookup cartservice.staging.svc.cluster.local: no such host | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "DNS_FAILURE",
    },
    {
        "text": "event_types: Unhealthy | log_lines: DNS lookup failure: SERVFAIL for redis-cart.staging.svc.cluster.local, CoreDNS not responding, dns timeout | pod_status_reason: None | termination_reason: None",
        "label": "DNS_FAILURE",
    },
    {
        "text": "event_types: BackOff, Unhealthy | log_lines: grpc: failed to resolve dns, name resolution error, could not connect: dns resolution failed | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "DNS_FAILURE",
    },
    {
        "text": "event_types: Unhealthy | log_lines: java.net.UnknownHostException: paymentservice, failed DNS lookup, unable to resolve service address | pod_status_reason: None | termination_reason: None",
        "label": "DNS_FAILURE",
    },
    {
        "text": "event_types: BackOff | log_lines: requests.exceptions.ConnectionError: DNS resolution failed, urllib3 NewConnectionError: Failed to establish connection, dns error | pod_status_reason: CrashLoopBackOff | termination_reason: Error",
        "label": "DNS_FAILURE",
    },
    {
        "text": "event_types: Unhealthy | log_lines: Error: getaddrinfo EAI_AGAIN, temporary DNS failure, cluster DNS not available, nameserver unreachable | pod_status_reason: None | termination_reason: None",
        "label": "DNS_FAILURE",
    },

    # ── NETWORK_POLICY_BLOCK ──
    {
        "text": "event_types: Unhealthy | log_lines: connection timed out to 10.96.0.15:5432, network policy blocking traffic, ETIMEDOUT on service call | pod_status_reason: None | termination_reason: None",
        "label": "NETWORK_POLICY_BLOCK",
    },
    {
        "text": "event_types: Unhealthy | log_lines: tcp connect to cartservice:7070 timed out, packets dropped by network policy, connection filtered | pod_status_reason: None | termination_reason: None",
        "label": "NETWORK_POLICY_BLOCK",
    },
    {
        "text": "event_types: Unhealthy | log_lines: i/o timeout connecting to upstream, network policy denied egress, connection to external service blocked | pod_status_reason: None | termination_reason: None",
        "label": "NETWORK_POLICY_BLOCK",
    },
    {
        "text": "event_types: Unhealthy | log_lines: dial tcp 10.244.2.5:8080: connect timeout, calico denied packet, network policy ingress rule blocked | pod_status_reason: None | termination_reason: None",
        "label": "NETWORK_POLICY_BLOCK",
    },
    {
        "text": "event_types: Unhealthy | log_lines: connection refused by network policy, iptables DROP rule matched, traffic between namespaces blocked | pod_status_reason: None | termination_reason: None",
        "label": "NETWORK_POLICY_BLOCK",
    },
    {
        "text": "event_types: Unhealthy | log_lines: EHOSTUNREACH no route to host, network policy preventing pod communication, cilium dropped packet | pod_status_reason: None | termination_reason: None",
        "label": "NETWORK_POLICY_BLOCK",
    },
    {
        "text": "event_types: Unhealthy | log_lines: upstream connect error or disconnect, connection reset by network policy, 503 no healthy upstream | pod_status_reason: None | termination_reason: None",
        "label": "NETWORK_POLICY_BLOCK",
    },
    {
        "text": "event_types: Unhealthy | log_lines: gRPC call failed UNAVAILABLE: network policy blocking port 443, inter-service communication denied | pod_status_reason: None | termination_reason: None",
        "label": "NETWORK_POLICY_BLOCK",
    },

    # ── RESOURCE_QUOTA_EXCEEDED ──
    {
        "text": "event_types: FailedCreate | log_lines: Error creating: pods is forbidden: exceeded quota, namespace staging ResourceQuota exceeded | pod_status_reason: None | termination_reason: None",
        "label": "RESOURCE_QUOTA_EXCEEDED",
    },
    {
        "text": "event_types: FailedCreate | log_lines: forbidden: exceeded quota: cpu-limit, requested: cpu=500m, used: cpu=3500m, limited: cpu=4000m | pod_status_reason: None | termination_reason: None",
        "label": "RESOURCE_QUOTA_EXCEEDED",
    },
    {
        "text": "event_types: FailedCreate | log_lines: exceeded quota: memory-limit, requested memory 2Gi exceeds remaining quota 512Mi | pod_status_reason: None | termination_reason: None",
        "label": "RESOURCE_QUOTA_EXCEEDED",
    },
    {
        "text": "event_types: FailedCreate | log_lines: pods quota exceeded: 10 pods allowed, 10 already exist, cannot schedule new pod | pod_status_reason: None | termination_reason: None",
        "label": "RESOURCE_QUOTA_EXCEEDED",
    },
    {
        "text": "event_types: FailedCreate | log_lines: forbidden: cannot create resource pods: LimitRange cpu default exceeded, minimum cpu requirement not met | pod_status_reason: None | termination_reason: None",
        "label": "RESOURCE_QUOTA_EXCEEDED",
    },
    {
        "text": "event_types: FailedCreate | log_lines: ResourceQuota admission error: requested resources exceed namespace limits, deployment blocked | pod_status_reason: None | termination_reason: None",
        "label": "RESOURCE_QUOTA_EXCEEDED",
    },
    {
        "text": "event_types: FailedCreate | log_lines: Error: exceeded quota persistentvolumeclaims, requested: storage=20Gi, limited: storage=10Gi | pod_status_reason: None | termination_reason: None",
        "label": "RESOURCE_QUOTA_EXCEEDED",
    },
    {
        "text": "event_types: FailedCreate | log_lines: namespace resource quota prevents scaling, cannot allocate additional replicas, quota limit reached | pod_status_reason: None | termination_reason: None",
        "label": "RESOURCE_QUOTA_EXCEEDED",
    },
]


def generate_training_file(output_path: str = "data/training/labeled_incidents.json"):
    """Save training data to JSON file."""
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    with open(output_path, "w") as f:
        json.dump(TRAINING_DATA, f, indent=2)

    # Print stats
    from collections import Counter
    label_counts = Counter(item["label"] for item in TRAINING_DATA)
    print(f"Training data saved to {output_path}")
    print(f"Total examples: {len(TRAINING_DATA)}")
    print("Per class:")
    for label, count in sorted(label_counts.items()):
        print(f"  {label}: {count}")


if __name__ == "__main__":
    generate_training_file()