"""Forced command for a dedicated transfer-only OpenSSH key on AutoDL."""

import json
import os
import shlex
import sys
from pathlib import Path

from transfer_core import IDENTIFIER


def permitted(original):
    words = shlex.split(original)
    if not words or words.pop(0) != "research-transfer-v1":
        return None
    if words in (["bridge"], ["status"], ["capabilities"], ["submit", "--stdin"]):
        return words
    if len(words) == 2 and words[0] in {"status", "check-source", "readback-dir", "verify-readback"} and IDENTIFIER.fullmatch(words[1]):
        return words
    return None


def main():
    try:
        action = permitted(os.environ.get("SSH_ORIGINAL_COMMAND", ""))
    except ValueError:
        action = None
    if action is None:
        print(json.dumps({"error": "SSH_COMMAND_DENIED", "detail": "This key only runs transfer queue commands."}),
              file=sys.stderr)
        return 126
    instance, state, scratch, source_root = sys.argv[1:]
    command = [sys.executable, "-B", str(Path(__file__).with_name("transfer.py")),
               "--instance", instance, "--cloud-state", state,
               "--cloud-scratch", scratch, "--cloud-source-root", source_root, "cloud", *action]
    os.execv(sys.executable, command)


if __name__ == "__main__":
    sys.exit(main())
