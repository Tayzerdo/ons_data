"""Create a fresh DuckDB database with the raw tables loaded from ci/fixtures.

Used by CI before `dbt build`:

    ONS_DB_PATH=data/ci.duckdb python ci/load_fixtures.py
"""

import os
from pathlib import Path

import duckdb

DB_PATH = Path(os.environ.get("ONS_DB_PATH", "data/ci.duckdb"))
FIXTURES = Path(__file__).parent / "fixtures"


def main() -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    DB_PATH.unlink(missing_ok=True)

    con = duckdb.connect(str(DB_PATH))
    con.execute((FIXTURES / "schema.sql").read_text())
    for csv in sorted(FIXTURES.glob("*.csv")):
        con.execute(f"copy raw.{csv.stem} from '{csv}' (header, delimiter ',')")
        rows = con.execute(f"select count(*) from raw.{csv.stem}").fetchone()[0]
        print(f"raw.{csv.stem}: {rows} rows")
    con.close()


if __name__ == "__main__":
    main()
