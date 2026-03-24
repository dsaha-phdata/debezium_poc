# Debezium CDC POC on AWS

Change Data Capture pipeline: **SQL Server 2019 → Debezium → Kafka → S3**

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│  SOURCE (SQL Server — pre-requisite, separate unit)             │
│                                                                  │
│   SQL Server 2019 (Docker on EC2)                               │
│     • DB created, snapshot isolation on, CDC enabled at DB      │
│     • Tables created, CDC enabled per table via ddl-dml.sh      │
└──────────────────────────┬──────────────────────────────────────┘
                           │  CDC transaction log
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│  DEBEZIUM CDC PIPELINE (the POC)                                │
│                                                                  │
│   Debezium Kafka Connect  ──────────────────►  S3 Sink          │
│        │  (port 8083)                            │              │
│        ▼                                         ▼              │
│   Kafka Topics                            S3 Bucket             │
│   (one per table)                  DB/schema/table/year/mo/day  │
│        │                                                         │
│        ▼                                                         │
│   Kafka UI (port 8080) — monitoring                             │
└─────────────────────────────────────────────────────────────────┘
```

**Two distinct concerns:**

| Unit | Purpose | Scripts |
|---|---|---|
| **SQL Server setup** | Source database — schema + data | `scripts/sqlserver/` |
| **Debezium CDC pipeline** | CDC capture and delivery | `scripts/aws/` + `scripts/register-connectors.sh` |

SQL Server runs on a **dedicated `t3.micro` EC2** (free-tier eligible, Developer Edition — supports CDC).  
The Debezium + Kafka stack runs on a **separate `t3.small` EC2**.

---

## Open-Source Alternatives for SQL Server Data Setup

If you want to replace the manual `ddl-dml.sh` approach with a dedicated tool:

| Tool | Best For |
|---|---|
| **[Flyway](https://flywaydb.org/)** | Versioned SQL migrations (DDL + seed data) in ordered files. Lightweight, CLI-first. |
| **[Liquibase](https://www.liquibase.org/)** | Like Flyway with rollback support; XML/YAML/SQL change sets. More features, more config. |
| **[dbt](https://www.getdbt.com/)** | SQL-based data transformations. Better suited for analytics pipelines than raw schema setup. |
| **[Faker + pyodbc](https://faker.readthedocs.io/)** | Python-based realistic mock data generation with direct SQL Server insertion. |
| **[DataFaker (Java)](https://www.datafaker.net/)** | Java library for synthetic data; pairs with JDBC. |
| **[sqlcmd scripts](https://learn.microsoft.com/en-us/sql/tools/sqlcmd/)** | Current approach — simple, no extra dependencies, SQL-native. |

For this POC the `sqlcmd`-based approach (`ddl-dml.sh`) is kept because it runs inside the existing Docker stack with no additional dependencies.

---

## Prerequisites

- AWS CLI installed and configured
- Git Bash (Windows) or bash (Linux/Mac)
- AWS IAM user with EC2 and S3 permissions
- Shell environment variables set:

```bash
export AWS_ACCESS_KEY_ID="..."
export AWS_SECRET_ACCESS_KEY="..."
export AWS_DEFAULT_REGION="ap-south-1"
```

Run at the start of every session:
```bash
source scripts/aws/login.sh
```

---

## Run Steps by Scenario

---

### First-Time Setup

```bash
source scripts/aws/login.sh

# Phase 1 — SQL Server
bash scripts/sqlserver/1-create-ec2.sh       # EC2 + Docker + container + key pair
bash scripts/sqlserver/2-setup-databases.sh  # create DBs + enable CDC
bash scripts/sqlserver/ddl-dml.sh            # create tables + seed data

# Phase 2 — Debezium pipeline
bash scripts/aws/1-create-s3-bucket.sh
bash scripts/aws/2-create-ec2.sh
bash scripts/aws/3-deploy-containers.sh      # reads SQLSERVER_EC2_IP from .env
bash scripts/aws/4-test.sh
```

> `all.sh` runs `1-create-s3-bucket.sh` → `2-create-ec2.sh` → `3-deploy-containers.sh` in one command.

---

### DML Only (insert/update/delete, no schema change)

```bash
# Edit config/sql-statements.ini [DML.*] section, then:
bash scripts/sqlserver/ddl-dml.sh
# Done — no Debezium changes needed
```

---

### DDL (new table)

```bash
# Edit config/sql-statements.ini [DDL.*] section, then:
bash scripts/sqlserver/ddl-dml.sh   # creates table, enables CDC per table, updates TABLE_LIST
bash scripts/aws/redeploy.sh        # pushes updated TABLE_LIST to Debezium connector
```

---

### New Database on Existing SQL Server

```bash
# 1. Add DB name to DB_NAMES in config/db-engines.ini (comma-separated):
#    DB_NAMES=demo-debezium,reporting
# 2. Add [DDL.sqlserver.reporting] section to config/sql-statements.ini, then:
bash scripts/sqlserver/2-setup-databases.sh  # creates new DB + enables CDC (skips existing DBs)
bash scripts/sqlserver/ddl-dml.sh            # tables + data in the new DB
bash scripts/aws/redeploy.sh                 # new S3 sink connector for the new DB
```

---

### New Database Engine (e.g. Postgres)

```bash
# 1. Add [engine.postgres] section to config/db-engines.ini
# 2. Add config/connector-postgres.json template
# 3. Provision the new DB server separately (outside this project)
bash scripts/aws/redeploy.sh                 # registers new source + sink connectors
```

---

### Config-Only Change (connector settings, S3 path, etc.)

```bash
# Edit anything in config/, then:
bash scripts/aws/redeploy.sh
```

---

### Cleanup

```bash
bash scripts/sqlserver/cleanup.sh   # drops DBs, terminates SQL Server EC2
bash scripts/aws/cleanup.sh         # terminates Debezium EC2, deletes S3 bucket — IRREVERSIBLE
```

---

## Scripts Reference

### SQL Server Setup (`scripts/sqlserver/`)

| Script | Purpose | When to run |
|---|---|---|
| `1-create-ec2.sh` | Create SQL Server EC2 (t3.small); create SSH key pair; install Docker; start SQL Server Developer; save `SQLSERVER_EC2_IP` to `.env` | **First time only** — exits if EC2 already running |
| `2-setup-databases.sh` | Enable SQL Agent; create each DB in `DB_NAMES`; enable snapshot isolation + CDC at DB level | After `1-create-ec2.sh`; **re-run to add new databases** (idempotent) |
| `setup-sqlserver.sh` | Wrapper — calls `1-create-ec2.sh` then `2-setup-databases.sh` | Convenience alias for first-time full setup |
| `ddl-dml.sh` | Execute DDL/DML from `sql-statements.ini`; auto-update TABLE_LIST | After `2-setup-databases.sh`; any time SQL data changes are needed |
| `cleanup.sh` | Drop all configured databases; terminate SQL Server EC2 + security group | Before or instead of full AWS teardown |

### Debezium CDC Pipeline (`scripts/aws/` + `scripts/`)

| Script | Purpose | When to run |
|---|---|---|
| `1-create-s3-bucket.sh` | Create S3 bucket, save to `.env` | First deploy only |
| `2-create-ec2.sh` | Create EC2 + security group + SSH key, save to `.env` | First deploy only |
| `3-deploy-containers.sh` | Install Docker, start all containers, register connectors | First deploy only |
| `register-connectors.sh` | Register all engine connectors from `db-engines.ini` | Adding a new engine |
| `redeploy.sh` | Sync config + update connectors (no container restart) | After DDL/DML or config changes |
| `4-test.sh` | Smoke-test Kafka UI, Connect API, S3 | Any time |
| `login.sh` | Verify AWS credentials / SSH into EC2 | Every session |
| `all.sh` | Run steps 1–3 sequentially | First deploy only |
| `cleanup.sh` | Terminate EC2, delete S3 bucket, remove key pair | **Irreversible** |

---

## Config Files

| File | Purpose |
|---|---|
| `config/db-engines.ini` | Single source of truth: all engine/DB/TABLE_LIST config |
| `config/connector-sqlserver.json` | Debezium SQL Server connector template |
| `config/s3-sink-connector-config.json` | Confluent S3 sink connector template |
| `config/sql-statements.ini` | SQL DDL/DML to run via `ddl-dml.sh` |

### `db-engines.ini` structure

```ini
[engine.sqlserver]
ENGINE_TYPE=sqlserver
DB_SERVER_NAME=sqlserver
DB_HOSTNAME=<sqlserver-ec2-ip>
DB_PORT=1433
DB_SCHEMA=dbo
DB_NAMES=demo-debezium,demo-debezium-finance
TABLE_LIST=demo-debezium.dbo.Customers,demo-debezium.dbo.Orders,demo-debezium.dbo.Products,demo-debezium-finance.dbo.Sales,demo-debezium-finance.dbo.Accounts
```

### `sql-statements.ini` format

```ini
[DDL.sqlserver.demo-debezium]
CREATE=CREATE TABLE dbo.Foo (...) || CREATE TABLE dbo.Bar (...)
EXEC=EXEC sys.sp_cdc_enable_table ... @source_name='Foo' ... || ...

[DML.sqlserver.demo-debezium]
INSERT=INSERT INTO dbo.Foo (...) VALUES (...) || INSERT INTO dbo.Foo (...) VALUES (...)
UPDATE=UPDATE dbo.Foo SET ... WHERE ...
DELETE=DELETE FROM dbo.Foo WHERE ...
```

- Separate multiple statements with `||`
- `CREATE` and `EXEC` must both be set or both empty
- Executed lines are auto-commented with a timestamp after each run

---

## Environment Variables

`.env` (created by deployment scripts, gitignored):

| Variable | Set By |
|---|---|
| `EC2_IP` | `2-create-ec2.sh` |
| `INSTANCE_ID` | `2-create-ec2.sh` |
| `SG_ID` | `2-create-ec2.sh` |
| `SQLSERVER_EC2_IP` | `1-create-ec2.sh` |
| `SQLSERVER_INSTANCE_ID` | `1-create-ec2.sh` |
| `SQLSERVER_SG_ID` | `1-create-ec2.sh` |
| `S3_BUCKET_NAME` | `1-create-s3-bucket.sh` |
| `AWS_DEFAULT_REGION` | shell environment |
| `DB_USERNAME` | manual — set before first deploy |
| `SA_PASSWORD` | manual — set before first deploy |

---

## Verification

```bash
# Kafka UI
http://<EC2_IP>:8080

# Connector status
curl http://<EC2_IP>:8083/connectors/sqlserver-connector/status
curl http://<EC2_IP>:8083/connectors/s3-sink-sqlserver-demo-debezium/status

# S3 output
aws s3 ls s3://<S3_BUCKET_NAME>/sqlserver/demo-debezium/ --recursive
```

---

## Cleanup

**SQL Server EC2 only:**
```bash
bash scripts/sqlserver/cleanup.sh   # drops databases + terminates SQL Server EC2
```

**All AWS resources (irreversible):**

```bash
bash scripts/sqlserver/cleanup.sh   # SQL Server EC2
bash scripts/aws/cleanup.sh         # Debezium EC2 + S3 bucket + key pair
```

---

## Troubleshooting

### Known Connector Bugs (fixed — do not revert)

These issues were discovered during live deployment. The config files are already corrected; this section explains why the settings must stay as-is.

#### Source connector: "no changes will be captured"

Debezium 2.x with `database.names` requires `table.include.list` in **2-part `schema.table` format** (e.g. `dbo.Customers`), not 3-part `db.schema.table`. `register-connectors.sh` automatically strips the `<db>.` prefix when building `SOURCE_TABLE_LIST`. Do not use `${TABLE_LIST}` directly in `connector-sqlserver.json`.

#### S3 sink FAILED: `partition.duration.ms=-1`

`TimeBasedPartitioner` requires an explicit positive `partition.duration.ms`. The S3 sink config includes `"partition.duration.ms": "86400000"` (daily). Do not remove this field.

#### S3 sink FAILED: `field 'ts_ms' does not exist`

The `RecordField` timestamp extractor needs `value.converter.schemas.enable: true` to see `ts_ms` at the top level of the Debezium envelope. With `false`, the converter strips the `{schema, payload}` wrapper and the field is invisible. Do not set `value.converter.schemas.enable` to `false`.

#### S3 data lands at wrong path

`s3.prefix` is not a valid Confluent S3 Sink 10.x property and is silently ignored. The correct property is `topics.dir`. The S3 sink config uses `"topics.dir": "${DB_SERVER_NAME}/${DB_NAME}/${DB_SCHEMA}"`, producing paths like `sqlserver/demo-debezium/dbo/Customers/year=YYYY/month=MM/day=dd/`.

---

### New table added but no CDC events appear

When adding a new table to a running Debezium connector, rows inserted **before** `redeploy.sh` are outside the current streaming LSN window. After redeploying, delete and re-insert the seed data using `ddl-dml.sh` so events are captured.

### `ddl-dml.sh` fails with QUOTED_IDENTIFIER error

sqlcmd sessions have `QUOTED_IDENTIFIER OFF` by default, which blocks creation of persisted computed columns (`AS (expr) PERSISTED`). Use plain column types in `sql-statements.ini` and supply the computed value explicitly in INSERT statements.
