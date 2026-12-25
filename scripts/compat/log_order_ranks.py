"""Generate relative page ranks from two isolated Loki 3.7.10 test streams.

Use one push per stream containing 64 messages "0" to "63" at the same
nanosecond in numeric order. Set structured metadata key to "fixed" for
app=calibration and to str(i % 5) for app=calibration2. After publication,
query each app separately with categorized labels and limits 1 through 64.
Supply HTTP JSON bodies as JSONL in limit, app, direction (forward then
backward) order. Pipe stdout through gofmt. No messages are embedded.
"""

import json
import sys


def ranks(responses):
    pages = [[]]
    for size in range(1, 65):
        variants = []
        for mixed in (False, True):
            for backward in (False, True):
                result = next(responses)
                if result["status"] != "success":
                    raise ValueError("unsuccessful reference response")
                stream, = result["data"]["result"]
                values = stream["values"]
                if len({entry[0] for entry in values}) != 1:
                    raise ValueError("expected one timestamp")
                expected = list(range(64))
                if backward:
                    expected.reverse()
                expected = expected[:size]
                if mixed:
                    expected.sort(key=lambda i: i % 5)
                order = [expected.index(int(entry[1])) for entry in values]
                if sorted(order) != list(range(size)):
                    raise ValueError(f"incomplete page at size {size}")
                variants.append(order)
        if any(page != variants[0] for page in variants):
            raise ValueError(f"ambiguous ordering at size {size}")
        pages.append(variants[0])
    if list(responses):
        raise ValueError("unexpected additional responses")
    return pages


if __name__ == "__main__":
    pages = ranks(map(json.loads, sys.stdin))
    print("// Code generated from Loki 3.7.10 HTTP calibration. DO NOT EDIT.")
    print("package proxy")
    print()
    print("// Relative page positions by returned size, independent of message content.")
    print("var tiedPageRanks = [...][]byte{")
    for size, page in enumerate(pages):
        print(f"{size}: {{" + ", ".join(map(str, page)) + "},")
    print("}")
