"""Read-only commissioning probe. Stop the collector before using it."""

import argparse
import sys

from .protocol import READ_ONLY
from .serialio import Repeater


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serial", default="auto")
    parser.add_argument("commands", nargs="+", choices=READ_ONLY)
    args = parser.parse_args()
    radio = Repeater(args.serial)
    failed = False
    try:
        for command in args.commands:
            result = radio.command(command)
            print(f"=== {command} {result.status} {len(result.raw)} bytes ===", flush=True)
            sys.stdout.buffer.write(result.raw)
            sys.stdout.buffer.flush()
            failed |= result.status != "complete"
    finally:
        radio.close()
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
