#!/usr/bin/env python3
"""Clean raw `kafka-console-consumer` output into a JSON file DataFlowX can ingest.

The console consumer (especially with --property print.key=true) emits:
  <message-key>\t{ ...pretty-printed JSON object spanning many lines... }
  <message-key>\t{ ... }
  ...
plus stray shell prompts at the top/bottom. That is neither a JSON array nor
newline-delimited JSON, so it can't be uploaded directly.

This script scans the text, extracts every balanced {...} JSON object (ignoring
keys and shell noise), validates each with json.loads, and writes a clean JSON
array — ready for POST /upload/json.

Usage:
    python3 scripts/kafka_logs_to_json.py INPUT.txt OUTPUT.json
"""
import json
import sys


def extract_objects(text: str) -> list[dict]:
    """Return every top-level balanced JSON object found in `text`."""
    objects = []
    depth = 0
    start = None
    in_string = False
    escape = False

    for i, ch in enumerate(text):
        if in_string:
            if escape:
                escape = False
            elif ch == "\\":
                escape = True
            elif ch == '"':
                in_string = False
            continue

        if ch == '"':
            in_string = True
        elif ch == "{":
            if depth == 0:
                start = i
            depth += 1
        elif ch == "}":
            if depth > 0:
                depth -= 1
                if depth == 0 and start is not None:
                    chunk = text[start:i + 1]
                    try:
                        objects.append(json.loads(chunk))
                    except json.JSONDecodeError as exc:
                        print(f"  ! skipped a malformed object: {exc}", file=sys.stderr)
                    start = None
    return objects


def main():
    if len(sys.argv) != 3:
        print(__doc__)
        sys.exit(1)

    in_path, out_path = sys.argv[1], sys.argv[2]
    with open(in_path, "r", encoding="utf-8", errors="replace") as f:
        text = f.read()

    records = extract_objects(text)
    if not records:
        print("No JSON objects found — is this really console-consumer output?")
        sys.exit(2)

    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(records, f, indent=2)

    # Quick summary
    keys = sorted({k for r in records for k in r})
    print(f"Extracted {len(records)} records into {out_path}")
    print(f"Fields per record: {len(keys)}")
    print(f"Sample fields: {', '.join(keys[:12])} ...")


if __name__ == "__main__":
    main()
