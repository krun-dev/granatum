#!/usr/bin/env python3
"""Keep production dependencies directed toward lower layers; tests may cross them."""
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parent.parent
LAYERS = {
    "support": set(),
    "model": {"model", "support"},
    "formats": {"model", "formats", "support"},
    "storage": {"model", "formats", "storage", "support"},
    "keeper": {"model", "formats", "storage", "keeper", "support"},
    "runtime": {"model", "formats", "storage", "keeper", "runtime", "support"},
    "sqlite": {"model", "formats", "storage", "keeper", "runtime", "sqlite", "support"},
    "app": {"model", "formats", "storage", "keeper", "runtime", "sqlite", "app", "support"},
}
REFERENCE = re.compile(r"\bcrate::([a-z_]+)::")


def main() -> int:
    errors = []
    checked = 0
    for path in sorted((ROOT / "src").rglob("*.rs")):
        relative = path.relative_to(ROOT / "src")
        if path.name in {"tests.rs", "product_tests.rs"} or "tests" in relative.parts:
            continue
        if len(relative.parts) == 1:
            if path.name not in {"main.rs", "lib.rs"}:
                errors.append(f"{relative}: place production modules in their owning layer")
            continue
        layer = relative.parts[0]
        if layer not in LAYERS:
            errors.append(f"{relative}: unregistered layer {layer}")
            continue
        checked += 1
        for number, line in enumerate(path.read_text().splitlines(), 1):
            for target in REFERENCE.findall(line):
                if target not in LAYERS[layer]:
                    errors.append(f"{relative}:{number}: {layer} must not depend on {target}")
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(f"granatum: module boundaries passed ({checked} production modules)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
