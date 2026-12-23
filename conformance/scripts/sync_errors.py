#!/usr/bin/env python3
"""Audit the proxy's client-facing error surface into the conformance registry.

Every message the proxy can return to a client is a compatibility contract: the status, the Loki errorType derived
from it, and the text. The scan collects them from the source (every error writer, http.Error and bodyless error
statuses, and the strings they format), classifies each site as a literal message, an error passed through the error
layer, a message formatted at run time, or no body, groups them by status, and seeds one registry file per failure
class under conformance/registry/loki/errors/ (only files that do not exist yet). It writes
conformance/registry/generated/proxy/errors.json.

The work is the Go command test/registry/cmd/syncerrors (it replaced the script's own code and writes the same bytes;
its tests replay the script's recorded answers). This file starts it from the repository root so the conformance gate
and the generators keep their entry point.

Usage: sync_errors.py
"""
import subprocess
import sys


def main(argv=None):
    done = subprocess.run(["go", "run", "./test/registry/cmd/syncerrors", *(sys.argv[1:] if argv is None else argv)])
    return done.returncode


if __name__ == "__main__":
    sys.exit(main())
