# MirrorJam experimental chart

Default mode validates YAML offline in a finite Kubernetes Job, with a nonroot read-only container, no service account token, no ingress or Service. Build and load the local image before installation.

```sh
helm lint charts/mirrorjam
helm template local charts/mirrorjam
helm install local charts/mirrorjam --wait --wait-for-jobs --timeout 5m
kubectl logs job/local-mirrorjam
helm uninstall local
```

For the replication experiment use only an isolated disposable single-node Kind cluster with both brokers listening on that node's loopback ports. Set mode=replicate and experimentalLocal.acknowledgeHostNetwork=true explicitly. See scripts/kind-smoke.sh. Host networking bypasses normal pod network isolation and may violate Pod Security Admission; never enable on a shared or production node. It is not the target production network architecture. Exclusive group ownership is required. Job retries are disabled; install a fresh release for another finite invocation. The chart does not support in-place Job mutation/upgrades, continuous workers, secrets or TLS/SASL yet. Never place credentials in the ConfigMap. No readiness probes for a finite Job, no public management endpoint. No published image or chart assumed.
