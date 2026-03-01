"""Service dependency graph for Google Online Boutique."""


# Static dependency graph for Online Boutique
# Maps service -> list of services it depends on (downstream)
ONLINE_BOUTIQUE_GRAPH = {
    "frontend": ["cartservice", "productcatalogservice", "currencyservice",
                  "shippingservice", "checkoutservice", "recommendationservice", "adservice"],
    "checkoutservice": ["cartservice", "productcatalogservice", "currencyservice",
                        "shippingservice", "paymentservice", "emailservice"],
    "recommendationservice": ["productcatalogservice"],
    "cartservice": ["redis-cart"],
    "loadgenerator": ["frontend"],
    "productcatalogservice": [],
    "currencyservice": [],
    "shippingservice": [],
    "paymentservice": [],
    "emailservice": [],
    "adservice": [],
    "redis-cart": [],
}

# Reverse graph: maps service -> list of services that depend on it (upstream)
REVERSE_GRAPH = {}
for service, deps in ONLINE_BOUTIQUE_GRAPH.items():
    for dep in deps:
        if dep not in REVERSE_GRAPH:
            REVERSE_GRAPH[dep] = []
        REVERSE_GRAPH[dep].append(service)


def get_related_services(service_name: str, depth: int = 2) -> list[str]:
    """BFS traversal to find related services up to given depth.

    Returns services that are upstream (depend on this service)
    and downstream (this service depends on).
    """
    related = set()
    visited = {service_name}

    # BFS queue: (service, current_depth)
    queue = [(service_name, 0)]

    while queue:
        current, current_depth = queue.pop(0)
        if current_depth >= depth:
            continue

        # Downstream dependencies
        for dep in ONLINE_BOUTIQUE_GRAPH.get(current, []):
            if dep not in visited:
                visited.add(dep)
                related.add(dep)
                queue.append((dep, current_depth + 1))

        # Upstream dependents
        for dependent in REVERSE_GRAPH.get(current, []):
            if dependent not in visited:
                visited.add(dependent)
                related.add(dependent)
                queue.append((dependent, current_depth + 1))

    return list(related)


def get_blast_radius(service_name: str) -> int:
    """Count how many services depend on the given service (upstream count)."""
    return len(REVERSE_GRAPH.get(service_name, []))