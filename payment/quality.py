"""Run dbt and persist its outcome for monitoring."""

import shutil
import subprocess
import sys
from contextlib import closing
from pathlib import Path

from payment.store import ROOT, connect


def main():
    dbt = shutil.which("dbt") or str(Path(sys.executable).with_name("dbt"))
    project = str(ROOT / "dbt")
    result = subprocess.run([dbt, "build", "--project-dir", project, "--profiles-dir", project], check=False)
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO pipeline_health (check_name, ok) VALUES ('dbt', %s)
               ON CONFLICT (check_name) DO UPDATE SET ok = excluded.ok, checked_at = clock_timestamp()""",
            (result.returncode == 0,),
        )
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
