# pulsar_postgres_project

Project for storing and processing pulsar observations with:
- PostgreSQL for metadata, indexing, and processing results
- HDF5 for large numerical arrays
- Python as the main interface for parsing, ingest, validation, and analysis

## Current architecture

The project uses a split storage model:
- PostgreSQL stores pulsars, raw files, observations, container references, ephemerides, and derived processing results
- HDF5 stores the large arrays themselves

This is a deliberate architectural choice. Raw observation matrices and profile arrays should not be stored directly in PostgreSQL.

## Current data model

The core entities are:
- `pulsar`
- `raw_file`
- `observation`
- `container`
- `container_dataset`
- `pulsar_ephemeris`

The processing/result entities already exist in schema:
- `processing_run`
- `observation_window`
- `observation_noise`

The planned next schema extension is:
- `pulsar_template`

## Observation model

One source `*_profiles.txt` file corresponds to one `observation`.

An observation stores:
- typed metadata parsed from the source header
- a reference to the raw pulses dataset in HDF5
- a reference to the average profile dataset in HDF5

For raw observations the current container model is:
- one HDF5 container per pulsar
- `kind='raw'`
- `version='v1'`

Dataset layout inside a raw container:
- `/sessions/<observation_id>/pulses`
- `/sessions/<observation_id>/avg_profile`

Average profile is computed from raw pulses as:
- subtract median baseline per pulse
- take the mean over pulses

## Project status

The database schema has already been rebuilt around the new ERD and the observation ingest pipeline is working.

Loaded pulsars:
- `B0301+19`
- `B0809+74`
- `B0950+08`
- `B1112+50`
- `B1133+16`
- `B1237+25`

At the current stage:
- observation ingest is implemented and working
- ATNF normalization and minimal ephemeris ingest are implemented
- HDF5 container references in PostgreSQL are working
- old `.npz` container code has been removed from the active codebase

Next major step:
- implement simplified template ingest for average-profile templates
- then implement on-pulse/off-pulse window detection and noise estimation

## Repository layout

Main source files:
- [`src/pulsar_db/profiles_parser.py`](src/pulsar_db/profiles_parser.py) parses raw `*_profiles.txt`
- [`src/pulsar_db/db_mapping.py`](src/pulsar_db/db_mapping.py) maps parsed observations into DB/container rows
- [`src/pulsar_db/atnf_loader.py`](src/pulsar_db/atnf_loader.py) queries ATNF through `psrqpy`
- [`src/pulsar_db/ingest.py`](src/pulsar_db/ingest.py) ingests observations into PostgreSQL + HDF5
- [`src/pulsar_db/template_parser.py`](src/pulsar_db/template_parser.py) parses template CSV files
- [`src/pulsar_db/template_mapping.py`](src/pulsar_db/template_mapping.py) builds template-side rows and dataset metadata
- [`src/pulsar_db/ingest_template.py`](src/pulsar_db/ingest_template.py) template ingest draft; present but still needs simplification
- [`src/pulsar_db/db.py`](src/pulsar_db/db.py) engine creation and environment loading
- [`src/pulsar_db/schema_utils.py`](src/pulsar_db/schema_utils.py) SQL migration application helpers
- [`src/pulsar_db/queries.py`](src/pulsar_db/queries.py) simple DB inspection helpers

Migrations:
- [`migrations/001_init.sql`](migrations/001_init.sql) current working base schema
- [`migrations/002_add_pulsar_template.sql`](migrations/002_add_pulsar_template.sql) planned template table migration

Scripts:
- [`scripts/apply_migrations.py`](scripts/apply_migrations.py)
- [`scripts/list_tables.py`](scripts/list_tables.py)
- [`scripts/smoke_test.py`](scripts/smoke_test.py)

Current notebooks:
- [`notebooks/smoke_test_new_ingest.ipynb`](notebooks/smoke_test_new_ingest.ipynb)
- [`notebooks/ingest_all_pulsars.ipynb`](notebooks/ingest_all_pulsars.ipynb)
- [`notebooks/03_validation.ipynb`](notebooks/03_validation.ipynb)

## Environment

The project expects a `.env` file with at least:

```env
DATABASE_URL=postgresql+psycopg://postgres:pulsar@127.0.0.1:55432/pulsar_db
RAW_DATA_ROOT="/media/akazantsev/Ultra Touch/pulsar_db_raw"
CONTAINER_ROOT=/.aux_mnt/pc009b/akazantsev/pulsar_db/containers
```

Notes:
- `RAW_DATA_ROOT` should be quoted if the path contains spaces
- `CONTAINER_ROOT` should be an absolute path
- template ingest may also use `TEMPLATE_ROOT`

## Installation

Recommended local setup:

```bash
python -m pip install -e .
```

This installs the project in editable mode and exposes the `pulsar_db` package for notebooks and scripts.

## Typical workflow

1. Configure `.env`
2. Apply schema migrations
3. Run smoke tests / validation helpers
4. Ingest observations
5. Validate DB counts and container linkage
6. Proceed to template ingest and downstream processing

Example migration apply:

```bash
python scripts/apply_migrations.py
```

Example smoke test:

```bash
python scripts/smoke_test.py
```

Example imports:

```python
from pulsar_db.ingest import ingest_one, ingest_pulsars
```

## Testing

The repository includes DB-backed pytest checks for:
- random observation truth comparison: raw `*_profiles.txt` vs PostgreSQL/HDF5
- random template truth comparison: source template CSV vs PostgreSQL/HDF5
- DB integrity checks for dataset roles, links, and stored shapes

Run tests from the project root with the project venv activated:

```bash
source .pulsar_db_venv/bin/activate
pytest -q
```

To change how many random rows are checked:

```bash
source .pulsar_db_venv/bin/activate
PULSAR_DB_TEST_SAMPLE_SIZE=5 pytest -q
```

Optional deterministic seed override:

```bash
source .pulsar_db_venv/bin/activate
PULSAR_DB_TEST_RANDOM_SEED=20260326 pytest -q
```

These tests expect:
- PostgreSQL to be running and reachable through `DATABASE_URL`
- template source CSV files to be accessible
- raw observation source files to be accessible
- HDF5 container paths stored in the database to exist on disk

## PostgreSQL in Apptainer

Below is a reproducible bootstrap flow for running PostgreSQL 16 in Apptainer/Singularity.

### 1. Create directories for image and data

```bash
mkdir -p "$HOME/pulsar_stack/images"
mkdir -p "$HOME/pulsar_stack/postgres16/data"
mkdir -p "$HOME/pulsar_stack/postgres16/logs"
```

### 2. Download the official PostgreSQL image as SIF

For reproducibility, use a fixed major version rather than `latest`.

```bash
apptainer pull "$HOME/pulsar_stack/images/postgres16.sif" docker://postgres:16
```

### 3. Check that PostgreSQL tools are present inside the image

```bash
apptainer exec "$HOME/pulsar_stack/images/postgres16.sif" postgres --version
apptainer exec "$HOME/pulsar_stack/images/postgres16.sif" initdb --version
apptainer exec "$HOME/pulsar_stack/images/postgres16.sif" pg_ctl --version
```

Typical output:

```text
postgres (PostgreSQL) 16.13 (Debian 16.13-1.pgdg13+1)
initdb (PostgreSQL) 16.13 (Debian 16.13-1.pgdg13+1)
pg_ctl (PostgreSQL) 16.13 (Debian 16.13-1.pgdg13+1)
```

### 4. Check which user the container sees

`initdb` should run as the same non-root user that will own the data files.

```bash
apptainer exec "$HOME/pulsar_stack/images/postgres16.sif" whoami
```

### 5. Initialize PostgreSQL cluster

Bind mounts keep data and logs on the host while exposing them inside the container as `/srv/pgdata` and `/srv/pglogs`.

```bash
apptainer exec \
  --cleanenv \
  --bind "$HOME/pulsar_stack/postgres16/data:/srv/pgdata" \
  --bind "$HOME/pulsar_stack/postgres16/logs:/srv/pglogs" \
  "$HOME/pulsar_stack/images/postgres16.sif" \
  /usr/lib/postgresql/16/bin/initdb -D /srv/pgdata -U postgres --auth-local=trust --auth-host=scram-sha-256
```

### 6. Configure and run PostgreSQL

Append settings to `postgresql.conf`:

```bash
cat >> "$HOME/pulsar_stack/postgres16/data/postgresql.conf" <<'EOF'
listen_addresses = '127.0.0.1'
port = 55432
unix_socket_directories = '/srv/pgdata'
logging_collector = on
log_directory = '/srv/pglogs'
log_filename = 'postgresql-%Y-%m-%d_%H%M%S.log'
EOF
```

Append access rules to `pg_hba.conf`:

```bash
cat >> "$HOME/pulsar_stack/postgres16/data/pg_hba.conf" <<'EOF'
host all all 127.0.0.1/32 scram-sha-256
host all all ::1/128 scram-sha-256
EOF
```

Check current instances:

```bash
apptainer instance list
```

Start PostgreSQL as an Apptainer instance:

```bash
apptainer instance run \
  --cleanenv \
  --bind "$HOME/pulsar_stack/postgres16/data:/srv/pgdata" \
  --bind "$HOME/pulsar_stack/postgres16/logs:/srv/pglogs" \
  --env PGDATA=/srv/pgdata \
  "$HOME/pulsar_stack/images/postgres16.sif" \
  pg16 \
  postgres -D /srv/pgdata -c config_file=/srv/pgdata/postgresql.conf
```

Check the instance list again:

```bash
apptainer instance list
```

Check that PostgreSQL responds:

```bash
apptainer exec instance://pg16 \
  /usr/lib/postgresql/16/bin/psql \
  -h /srv/pgdata -p 55432 -U postgres -d postgres \
  -c "select version();"
```

Stop the instance when needed:

```bash
apptainer instance stop pg16
```

### 7. Set password for `postgres`

```bash
apptainer exec instance://pg16 \
  /usr/lib/postgresql/16/bin/psql \
  -h /srv/pgdata -p 55432 -U postgres -d postgres \
  -c "ALTER USER postgres WITH PASSWORD 'pulsar';"
```

### 8. Create database `pulsar_db`

```bash
apptainer exec instance://pg16 \
  /usr/lib/postgresql/16/bin/psql \
  -h /srv/pgdata -p 55432 -U postgres -d postgres \
  -c "CREATE DATABASE pulsar_db;"
```

### 9. Check TCP connection

```bash
apptainer exec instance://pg16 \
  /usr/lib/postgresql/16/bin/psql \
  "postgresql://postgres:pulsar@127.0.0.1:55432/pulsar_db" \
  -c "select 1;"
```

## Database reset / rebuild

When schema changes require a full reset, the usual workflow is:

### 1. Make sure instance `pg16` is running

```bash
apptainer instance list
```

If needed, start it:

```bash
apptainer instance run \
  --cleanenv \
  --bind "$HOME/pulsar_stack/postgres16/data:/srv/pgdata" \
  --bind "$HOME/pulsar_stack/postgres16/logs:/srv/pglogs" \
  --env PGDATA=/srv/pgdata \
  "$HOME/pulsar_stack/images/postgres16.sif" \
  pg16 \
  postgres -D /srv/pgdata -c config_file=/srv/pgdata/postgresql.conf
```

### 2. Drop and recreate `pulsar_db`

Connect to the service database `postgres`, not to `pulsar_db`.

```bash
apptainer exec instance://pg16 \
  /usr/lib/postgresql/16/bin/psql \
  "postgresql://postgres:pulsar@127.0.0.1:55432/postgres" \
  -c "DROP DATABASE IF EXISTS pulsar_db WITH (FORCE);"
```

```bash
apptainer exec instance://pg16 \
  /usr/lib/postgresql/16/bin/psql \
  "postgresql://postgres:pulsar@127.0.0.1:55432/postgres" \
  -c "CREATE DATABASE pulsar_db;"
```

### 3. Verify that the new database is reachable

```bash
apptainer exec instance://pg16 \
  /usr/lib/postgresql/16/bin/psql \
  "postgresql://postgres:pulsar@127.0.0.1:55432/pulsar_db" \
  -c "select current_database();"
```

### 4. Apply current schema migration

From the project root:

```bash
source .pulsar_db_venv/bin/activate
python scripts/apply_migrations.py
```

### 5. Check that tables were created

```bash
python scripts/list_tables.py
```

Or directly through `psql`:

```bash
apptainer exec instance://pg16 \
  /usr/lib/postgresql/16/bin/psql \
  "postgresql://postgres:pulsar@127.0.0.1:55432/pulsar_db" \
  -c "\dt"
```

## HDF5 access pattern

The intended access path is:

`observation -> container_dataset -> container -> HDF5`

Typical direct HDF5 usage:

```python
from pathlib import Path
import h5py

container_path = Path(result.container_path)

with h5py.File(container_path, "r") as h5:
    avg_profile = h5[result.avgprof_dataset_key][:]
    pulses = h5[result.pulses_dataset_key]
    pulse0 = pulses[0, :]
```

## Template ingest direction

Template support is partially scaffolded but should follow a simplified model:
- do not create pulsars through ATNF during template ingest
- do not touch `pulsar_ephemeris`
- require that pulsar already exists in DB
- read template CSV
- write template dataset into HDF5
- add `container_dataset`
- add `pulsar_template`

## Planned processing pipeline

After template ingest:
- create `processing_run`
- read observation average profile
- read corresponding pulsar template
- determine on-pulse/off-pulse boundaries
- write `observation_window`
- compute off-pulse noise statistics
- write `observation_noise`
