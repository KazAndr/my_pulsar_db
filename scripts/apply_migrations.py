from pathlib import Path
from pulsar_db.schema_utils import apply_sql_file


def main() -> None:
    apply_sql_file(Path("migrations/001_init.sql"))
    print("Migration applied: migrations/001_init.sql")


if __name__ == "__main__":
    main()
