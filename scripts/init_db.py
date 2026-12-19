"""Create/upgrade the SafeNest schema on any PostgreSQL 15+ server (no psql needed).

    python -m scripts.init_db                  # applies the install files to $DATABASE_URL
    python -m scripts.init_db --no-replication # skip the cloud publication (12)

Install files (the other sql/NN_*.sql files are the lab scripts of the report: data generator,
tests, optimisation, index study, fragmentation ... they are run on purpose, not installed).

The scripts are idempotent - running them again is harmless.
Needs a role that may create tables, roles and policies (e.g. the database owner/superuser).
"""
import argparse
import os

from app import db

SQL_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sql")
INSTALL = ["01_schema.sql", "03_programs.sql", "04_security.sql", "12_replication.sql",
           "13_reports.sql"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-replication", action="store_true", help="skip 12_replication.sql")
    args = ap.parse_args()
    files = [os.path.join(SQL_DIR, n) for n in INSTALL]
    with db.connect() as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            for f in files:
                name = os.path.basename(f)
                if args.no_replication and name.startswith("12_"):
                    print(f"skip   {name}")
                    continue
                print(f"apply  {name}", flush=True)
                with open(f, encoding="utf-8") as fh:
                    cur.execute(fh.read())
            cur.execute("SELECT count(*) FROM pg_tables WHERE schemaname = 'public'")
            print(f"done: {cur.fetchone()[0]} tables in schema public")


if __name__ == "__main__":
    main()
