"""Run dbt and persist its outcome and bounded check report."""

import json
import shutil
import subprocess
import sys
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from payment.operational_log import record
from payment.store import ROOT, connect


def check_report(path: Path):
    if not path.is_file():
        return None
    results = json.loads(path.read_text())["results"]
    return {
        "total": len(results),
        "passed": sum(row["status"] in {"pass", "success"} for row in results),
        "failed_checks": [
            {"name": row["unique_id"], "status": row["status"], "failure_count": row.get("failures")}
            for row in results if row["status"] in {"fail", "error", "warn"}
        ][:20],
    }


def main():
    dbt = shutil.which("dbt") or str(Path(sys.executable).with_name("dbt"))
    project = str(ROOT / "dbt")
    started_at = datetime.now(timezone.utc).isoformat()
    with TemporaryDirectory(prefix="payment-dbt-") as target:
        result = subprocess.run(
            [dbt, "build", "--project-dir", project, "--profiles-dir", project, "--target-path", target],
            check=False,
        )
        report = check_report(Path(target) / "run_results.json")
    ok = result.returncode == 0
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO pipeline_health (check_name, ok) VALUES ('dbt', %s)
               ON CONFLICT (check_name) DO UPDATE SET ok = excluded.ok, checked_at = clock_timestamp()""",
            (ok,),
        )
    record("dbt", "run_succeeded" if ok else "run_failed",
           started_at=started_at, exit_code=result.returncode, quality_report=report)
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
