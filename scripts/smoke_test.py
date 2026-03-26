from pulsar_db.queries import test_connection


def main() -> None:
    value = test_connection()
    print(f"select 1 -> {value}")


if __name__ == "__main__":
    main()
