"""Run a labelled model release replay on the public scikit-learn digits dataset."""

import argparse
import json
import math
import platform
import time
from pathlib import Path

import sklearn
from sklearn.datasets import load_digits
from sklearn.model_selection import train_test_split
from sklearn.neighbors import KNeighborsClassifier
from sklearn.svm import SVC

MAX_ACCURACY_DROP = 0.01
MAX_P95_INCREASE_MS = 2.0
MIN_CASES = 400


def evaluate(predict, features, labels):
    outputs, durations = [], []
    for feature in features:
        started = time.perf_counter_ns()
        try:
            prediction = int(predict(feature.reshape(1, -1))[0])
        except RuntimeError:
            prediction = None
        durations.append((time.perf_counter_ns() - started) / 1_000_000)
        outputs.append(prediction)

    ordered = sorted(durations)
    return {
        "cases": len(outputs),
        "accuracy": sum(result == int(label) for result, label in zip(outputs, labels))
        / len(outputs),
        "p95_inference_ms": ordered[math.ceil(len(ordered) * 0.95) - 1],
        "fallbacks_required": outputs.count(None),
    }, outputs


def compare(baseline, candidate):
    checks = {
        "paired_sample_size": baseline["cases"] == candidate["cases"] >= MIN_CASES,
        "accuracy_floor": candidate["accuracy"]
        >= baseline["accuracy"] - MAX_ACCURACY_DROP,
        "latency_budget": candidate["p95_inference_ms"]
        <= baseline["p95_inference_ms"] + MAX_P95_INCREASE_MS,
        "no_candidate_errors": candidate["fallbacks_required"] == 0,
    }
    return {"decision": "promote" if all(checks.values()) else "hold", "checks": checks}


def broken_model(_):
    raise RuntimeError("Replay control: candidate unavailable")


def split_digits():
    features, labels = load_digits(return_X_y=True)
    return train_test_split(
        features, labels, test_size=0.25, random_state=17, stratify=labels
    )


def fit_model(version, train, labels):
    if version == "knn":
        model = KNeighborsClassifier(n_neighbors=3, n_jobs=1)
    elif version == "svc":
        model = SVC()
    else:
        raise ValueError(f"Unknown model version: {version}")
    return model.fit(train, labels).predict


def release_replay():
    train, holdout, y_train, y_holdout = split_digits()
    primary = fit_model("knn", train, y_train)
    candidate = fit_model("svc", train, y_train)
    for predict in (primary, candidate):
        predict(holdout[:1])

    baseline, primary_outputs = evaluate(primary, holdout, y_holdout)
    shadow, candidate_outputs = evaluate(candidate, holdout, y_holdout)
    gate = compare(baseline, shadow)

    # The promotion changes the replay's active model. The live pilot must own its
    # own routing. Use paired baseline responses when the injected candidate fails.
    active = candidate if gate["decision"] == "promote" else primary
    _, active_outputs = evaluate(active, holdout, y_holdout)
    failed_candidate, _ = evaluate(broken_model, holdout, y_holdout)
    negative = compare(baseline, failed_candidate)

    # Inject the failure into the active route and exercise the fallback call.
    active = broken_model
    fallback_count = 0

    def predict_with_fallback(features):
        nonlocal fallback_count
        try:
            return active(features)
        except RuntimeError:
            fallback_count += 1
            return primary(features)

    _, fallback_outputs = evaluate(predict_with_fallback, holdout, y_holdout)
    failure_fallback_count = fallback_count
    active = primary
    _, rolled_back_outputs = evaluate(predict_with_fallback, holdout, y_holdout)
    active_matches_candidate = active_outputs == candidate_outputs

    return {
        "scope": "offline CPU replay on held-out labelled images",
        "dataset": "scikit-learn digits",
        "scikit_learn": sklearn.__version__,
        "machine": platform.machine(),
        "train_cases": len(train),
        "baseline": baseline,
        "shadow": shadow,
        "shadow_disagreements": sum(
            old != new for old, new in zip(primary_outputs, candidate_outputs)
        ),
        "shadow_gate": gate,
        "promoted_outputs_match_candidate": active_matches_candidate,
        "negative_control": negative,
        "injected_failures": failed_candidate["fallbacks_required"],
        "fallback_calls": failure_fallback_count,
        "fallback_calls_after_rollback": fallback_count - failure_fallback_count,
        "baseline_outputs_preserved_by_fallback": fallback_outputs == primary_outputs,
        "rollback_outputs_match_baseline": rolled_back_outputs == primary_outputs,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    report = release_replay()
    output = json.dumps(report, indent=2, sort_keys=True) + "\n"
    args.report.write_text(output, encoding="utf-8")
    print(output, end="")
    passed = (
        report["shadow_gate"]["decision"] == "promote"
        and report["promoted_outputs_match_candidate"]
        and report["negative_control"]["decision"] == "hold"
        and report["fallback_calls"] == report["baseline"]["cases"]
        and report["fallback_calls_after_rollback"] == 0
        and report["baseline_outputs_preserved_by_fallback"]
        and report["rollback_outputs_match_baseline"]
    )
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
