"""
Test runner.
Supports --unit, --integration, or all tests by default.
"""
import sys

import pytest

if __name__ == "__main__":
    args = ["../tests/", "-v", "--tb=short"]

    if "--integration" in sys.argv:
        args.append("-m")
        args.append("integration")
    elif "--unit" in sys.argv:
        args.append("-m")
        args.append("not integration")

    sys.exit(pytest.main(args))
