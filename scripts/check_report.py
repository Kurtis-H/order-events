"""Check a Surefire run failed exactly the expected tests, and nothing else.

A planted bug only counts as caught if the test written for it fails. If an unrelated
test fails instead (or as well), the run proves something else.

    python scripts/check_report.py service/target/surefire-reports zeroCapacityIsRejected ...
"""

from __future__ import annotations

import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path


def results(folder: Path) -> tuple[set[str], set[str]]:
    ran: set[str] = set()
    failed: set[str] = set()
    for report in folder.glob("TEST-*.xml"):
        for case in ET.parse(report).getroot().iter("testcase"):
            name = re.split(r"[(\[]", case.get("name", ""), maxsplit=1)[0].strip()
            ran.add(name)
            if case.find("failure") is not None or case.find("error") is not None:
                failed.add(name)
    return ran, failed


def main() -> int:
    folder, expected = Path(sys.argv[1]), set(sys.argv[2:])
    ran, failed = results(folder)
    missing = expected - ran
    if missing:
        print(f"  did not run: {sorted(missing)}")
        return 1
    if failed != expected:
        print(f"  expected to fail: {sorted(expected)}")
        print(f"  actually failed:  {sorted(failed)}")
        return 1
    print(
        f"  caught by {', '.join(sorted(failed))}; the other {len(ran) - len(failed)} passed"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
