from pulsar_db.queries import list_tables


def main() -> None:
    df = list_tables()
    if df.empty:
        print("No tables found in schema public")
    else:
        print(df.to_string(index=False))


if __name__ == "__main__":
    main()
