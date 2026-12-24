"""Allows `python -m durableq ...`."""

import sys

from durableq.cli import main

if __name__ == "__main__":
    sys.exit(main())
