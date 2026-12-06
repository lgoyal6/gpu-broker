# Model release pilot

A runnable offline release exercise on the public scikit-learn digits dataset.
It freezes a stratified train and holdout split, compares both classifiers on
the same cases, holds a deliberately broken candidate, and compares fallback
and rollback outputs with the original primary. Reported latency is warm
single-item CPU inference time.

```bash
uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python -r examples/model_release/requirements.txt
.venv/bin/python examples/model_release/replay.py --report /tmp/model-release.json
```

For a configured club pilot whose lab worker has the checkout and dependencies,
submit the same command through GPU Broker's existing local pilot mode with
worker-side absolute paths. Use a unique, writable report path per run.

```bash
gpu submit --pilot --hours 1 -- python /path/to/gpu-broker/examples/model_release/replay.py --report /tmp/model-release.json
```

## Live acceptance

Pick a model workflow with actual pilot users and a reliable outcome label.
Over four weeks, measure request counts, p95 end-to-end response time, failures,
fallbacks and labelled quality. Compare the candidate on paired requests
without exposing its response to users. Decide whether to release against
thresholds set before shadowing, then record a rollback drill and follow-up
traffic. Keep replay and real workflow measurements in separate reports.

## Kubernetes release drill

Use a dedicated local kind cluster and a separate kubeconfig. The script
tests the ready network endpoint with 450 labelled requests per phase and
compares response fingerprints before and after rollback.

```bash
cd examples/model_release
export KUBECONFIG="$(mktemp)"
kind create cluster --name resume-gap-inference --kubeconfig "$KUBECONFIG"
docker build -t resume-gap-model-release:local .
kind load docker-image resume-gap-model-release:local --name resume-gap-inference
bash verify_kubernetes.sh /tmp/model-release-kubernetes
kind delete cluster --name resume-gap-inference --kubeconfig "$KUBECONFIG"
rm "$KUBECONFIG"
```

The drill starts with the k-nearest-neighbors release, deploys the SVC
candidate, then attempts a revision that cannot start. It checks that the
ready candidate continues serving through the failed rollout and explicitly
restores the original revision. Requests are controlled lab traffic.
