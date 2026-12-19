"""Create/upgrade the SafeNest schema on any PostgreSQL 15+ server (no psql needed).

    python -m scripts.init_db                  # applies sql/01..05 to $DATABASE_URL
    python -m scripts.init_db --no-replication # skip the cloud publication (04)

The scripts are idempotent - running them again is harmless.
Needs a role that may create tables, roles and policies (e.g. the database owner/superuser).
"""
import argparse
import glob
import os

from app import db

SQL_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sql")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-replication", action="store_true", help="skip 04_replication.sql")
    args = ap.parse_args()
    files = sorted(glob.glob(os.path.join(SQL_DIR, "0*.sql")))
    with db.connect() as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            for f in files:
                name = os.path.basename(f)
                if args.no_replication and name.startswith("04_"):
                    print(f"skip   {name}")
                    continue
                print(f"apply  {name}", flush=True)
                with open(f, encoding="utf-8") as fh:
                    cur.execute(fh.read())
            cur.execute("SELECT count(*) FROM pg_tables WHERE schemaname = 'public'")
            print(f"done: {cur.fetchone()[0]} tables in schema public")


if __name__ == "__main__":
    main()
