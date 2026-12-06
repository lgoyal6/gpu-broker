"""Compare responses across model releases over the Kubernetes service."""

import argparse
import hashlib
import json
from urllib.error import URLError
from urllib.request import Request, urlopen

from replay import evaluate, split_digits


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("url")
    parser.add_argument("version")
    args = parser.parse_args()
    _, holdout, _, labels = split_digits()

    def predict(features):
        request = Request(
            args.url.rstrip("/") + "/predict",
            data=json.dumps({"pixels": features[0].astype(int).tolist()}).encode(),
            headers={"Content-Type": "application/json"},
        )
        try:
            with urlopen(request, timeout=5) as response:
                result = json.load(response)
        except URLError as error:
            raise RuntimeError("Inference request failed") from error
        if result["version"] != args.version:
            raise RuntimeError(f"Expected {args.version}, observed {result['version']}")
        return [result["digit"]]

    metrics, predictions = evaluate(predict, holdout, labels)
    metrics["version"] = args.version
    metrics["p95_http_ms"] = metrics.pop("p95_inference_ms")
    metrics["request_errors"] = metrics.pop("fallbacks_required")
    metrics["output_sha256"] = hashlib.sha256(
        json.dumps(predictions).encode()
    ).hexdigest()
    print(json.dumps(metrics, indent=2))
    return int(metrics["request_errors"] > 0)


if __name__ == "__main__":
    raise SystemExit(main())
