# Debezium CDC POC — Knowledge Base

> **Generated**: 2026-03-23  
> **Scope**: Full project analysis — architecture, file inventory, dependency map, workflows, and operational notes.

---

## Companion: Copilot Memory Map

A companion memory map is maintained by **VS Code Copilot** at:
```
/memories/repo/debezium_poc.md
```
This file is stored internally by the VS Code Copilot extension (outside the git-tracked repo directory) and is loaded automatically as context in future Copilot sessions scoped to this workspace. It contains a condensed version of the project structure, service table, environment variables, CDC tables, and key workflows — optimized for fast AI context loading.

To view or update it, use the Copilot memory tool with path `/memories/repo/debezium_poc.md`.

> **Note**: This file is managed by VS Code Copilot and is not a tracked git file. No `.gitignore` entry is required, but `.copilot/` and `memories/` directory patterns are listed in `.gitignore` as a precaution.

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Architecture](#2-architecture)
3. [File Inventory & Purpose](#3-file-inventory--purpose)
4. [Docker Services](#4-docker-services)
5. [Database Schema](#5-database-schema)
6. [Connector Configuration](#6-connector-configuration)
7. [Environment Variables](#7-environment-variables)
8. [Dependency Map](#8-dependency-map)
9. [Kafka Topics & Data Flow](#9-kafka-topics--data-flow)
10. [Operational Workflows](#10-operational-workflows)
11. [Scripts Reference (Detailed)](#11-scripts-reference-detailed)
12. [Config Files Reference (Detailed)](#12-config-files-reference-detailed)
13. [Security Notes](#13-security-notes)
14. [Troubleshooting](#14-troubleshooting)
15. [High-Level Design: Planned Enhancements](#15-high-level-design-planned-enhancements)

---

## 1. Project Overview

A **Change Data Capture (CDC) proof-of-concept** using Debezium on AWS.

| Attribute | Value |
|---|---|
| Purpose | Stream row-level SQL Server changes to Amazon S3 in real time |
| Stack | SQL Server 2019, Debezium 2.5, Apache Kafka 7.5.0, Confluent S3 Sink 10.5.7 |
| Deployment | Single AWS EC2 instance (Ubuntu, t3.large) running all services in Docker |
| Region | ap-south-1 (configurable) |
| Database | `demo-debezium` |

---

## 2. Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│  SOURCE DATABASE (pre-requisite — separate concern)                  │
│                                                                      │
│   SQL Server 2019 (Docker on EC2)                                    │
│     1-create-ec2.sh     →  EC2, Docker, SQL Server container         │
│     2-setup-databases.sh →  CREATE DB, SQL Agent, CDC at DB level     │
│     ddl-dml.sh           →  CREATE TABLE, sp_cdc_enable_table, INSERT │
└──────────────────────────────┬──────────────────────────────────────┘
                               │  CDC transaction log
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│  DEBEZIUM CDC PIPELINE (the POC)                                     │
│                                                                      │
│   Debezium Kafka Connect  ──────────────────►  Confluent S3 Sink    │
│        │  (port 8083)                               │               │
│        ▼                                            ▼               │
│   Kafka Topics                             S3 Bucket                │
│   (one per table)                  DB/schema/table/year/mo/day      │
│        │                                                             │
│        ▼                                                             │
│   Kafka UI (port 8080) — monitoring                                 │
└─────────────────────────────────────────────────────────────────────┘
```

**Design principle — two distinct units:**

| Unit | Concern | Scripts |
|---|---|---|
| **SQL Server data setup** | Source DB schema + data ingestion | `scripts/sqlserver/` |
| **Debezium CDC pipeline** | CDC capture + Kafka + S3 delivery | `scripts/aws/` + `scripts/register-connectors.sh` |

The SQL Server setup is a **pre-requisite** for the CDC pipeline, but is not part of it. This separation allows the CDC pipeline to be used with any compliant source without coupling to the demo data ingestion workflow.

**Data flow path:**

```
SQL INSERT/UPDATE/DELETE (via ddl-dml.sh or any source)
  → SQL Server CDC log (transaction log)
  → Debezium reads CDC log
  → Publishes to Kafka topic: sqlserver.<db>.dbo.<TableName>
  → RegexRouter reduces topic to just <TableName>
  → S3 Sink consumes topic
  → Writes JSON to S3: s3://<bucket>/<DB_SERVER_NAME>/<db>/<schema>/<Table>/year=YYYY/month=MM/day=dd/
```

**Network:** All containers share `debezium-network` (bridge).  
Container-to-container: use container names (`kafka:29092`, `sqlserver:1433`).  
Host-to-container: use `localhost:9092`, `localhost:1433`, etc.

---

## 3. File Inventory & Purpose

```
debezium_poc/
│
├── README.md                               ← Primary human docs / runbook
├── .gitignore
├── .env                                    ← RUNTIME SECRETS — gitignored, created by scripts
├── KNOWLEDGE_BASE.md                       ← THIS FILE — gitignored
│
├── config/
│   ├── db-engines.ini                      ← SINGLE SOURCE OF TRUTH: engine/DB/TABLE_LIST config
│   ├── connector-sqlserver.json            ← Debezium SQL Server connector template
│   ├── s3-sink-connector-config.json       ← Confluent S3 sink connector template (per DB)
│   └── sql-statements.ini                  ← DDL/DML to run via ddl-dml.sh; auto-archived
│
├── docker/
│   └── docker-compose.yml                  ← 4 Docker services (zookeeper, kafka, debezium-connect, kafka-ui)
│
└── scripts/
    ├── register-connectors.sh              ← Multi-engine connector registration (runs on EC2)
    │
    ├── sqlserver/                          ← SQL Server data ingestion (pre-requisite, source DB)
    │   ├── 1-create-ec2.sh                 ← EC2 + Docker + SQL Server container (first-time only)
    │   ├── 2-setup-databases.sh            ← SQL Agent + CREATE DB + CDC at DB level (re-runnable)
    │   ├── setup-sqlserver.sh              ← Wrapper: calls 1-create-ec2.sh then 2-setup-databases.sh
    │   └── ddl-dml.sh                      ← CREATE TABLE + CDC per table + DML; updates TABLE_LIST
    │
    └── aws/                                ← Debezium CDC pipeline deployment
        ├── login.sh                        ← SOURCE this: loads/verifies AWS credentials
        ├── 1-create-s3-bucket.sh           ← Creates S3 bucket → S3_BUCKET_NAME to .env
        ├── 2-create-ec2.sh                 ← Creates EC2 + SG + key pair → EC2_IP to .env
        ├── 3-deploy-containers.sh          ← FIRST DEPLOY: Docker + containers + connectors
        ├── 4-test.sh                       ← Smoke test: UI, Connect API, SQL Server, S3
        ├── ddl-dml.sh                      ← REDIRECT stub → scripts/sqlserver/ddl-dml.sh
        ├── redeploy.sh                     ← Sync config + update connectors (no container restart)
        ├── all.sh                          ← Runs steps 1–3 (first deploy only)
        ├── cleanup.sh                      ← IRREVERSIBLE: terminates EC2, deletes S3
        └── _2-create-rds.sh.retired        ← Retired RDS-based script
```

---

## 4. Docker Services

All defined in [docker/docker-compose.yml](docker/docker-compose.yml).

> **SQL Server is NOT in docker-compose.** It runs on a separate EC2 (`t2.micro`), managed by `scripts/sqlserver/1-create-ec2.sh` (EC2 setup) and `scripts/sqlserver/2-setup-databases.sh` (DB setup).

| Service Name | Container Name | Image | Ports | Role |
|---|---|---|---|---|
| zookeeper | debezium-zookeeper | confluentinc/cp-zookeeper:7.5.0 | 2181 | Kafka coordination |
| kafka | debezium-kafka | confluentinc/cp-kafka:7.5.0 | 9092, 29092 | Message broker |
| debezium-connect | debezium-connect | debezium/connect:2.5 | 8083 | Kafka Connect + Debezium + S3 Sink |
| kafka-ui | debezium-kafka-ui | provectuslabs/kafka-ui:latest | 8080 | Web monitoring UI |

### Start Order (Docker `depends_on`)
```
zookeeper → kafka → debezium-connect
                 → kafka-ui
```

Debezium Connect connects to SQL Server via `DB_HOSTNAME` (the SQL Server EC2 IP, set by `1-create-ec2.sh`).

### Special: debezium-connect startup
On first start, the container's `command` bootstrap script:
1. Checks if `/kafka/connect/confluentinc-kafka-connect-s3` exists
2. If not, downloads Confluent S3 Sink Connector v10.5.7 from Confluent CDN
3. Installs JARs into the plugin directory
4. Starts Kafka Connect via `/docker-entrypoint.sh start`

### Memory settings (optimized for t3.large)
| Service | Max Heap |
|---|---|
| sqlserver | 512 MB (MSSQL_MEMORY_LIMIT_MB) |
| kafka | 256 MB |
| debezium-connect | 256 MB |
| zookeeper | 128 MB |
| kafka-ui | 128 MB |

---

## 5. Database Schema

> Note: Databases are created by `scripts/sqlserver/2-setup-databases.sh`. Tables are created via `scripts/sqlserver/ddl-dml.sh` (driven by `config/sql-statements.ini`).

Both databases have snapshot isolation enabled, CDC enabled at DB level, and SQL Server Agent enabled.

---

### Database: `demo-debezium`

#### `dbo.Customers`
| Column | Type | Constraints |
|---|---|---|
| CustomerId | INT | PK, IDENTITY(1,1) |
| FirstName | NVARCHAR(100) | NOT NULL |
| LastName | NVARCHAR(100) | NOT NULL |
| Email | NVARCHAR(255) | UNIQUE, NOT NULL |
| Phone | NVARCHAR(20) | |
| Address | NVARCHAR(255) | |
| CreatedAt | DATETIME | DEFAULT GETUTCDATE() |
| UpdatedAt | DATETIME | DEFAULT GETUTCDATE() |

#### `dbo.Orders`
| Column | Type | Constraints |
|---|---|---|
| OrderId | INT | PK, IDENTITY(1,1) |
| CustomerId | INT | FK → Customers.CustomerId |
| OrderDate | DATETIME | DEFAULT GETUTCDATE() |
| Amount | DECIMAL(10,2) | NOT NULL |
| Status | NVARCHAR(50) | DEFAULT 'Pending' |
| CreatedAt | DATETIME | DEFAULT GETUTCDATE() |
| UpdatedAt | DATETIME | DEFAULT GETUTCDATE() |

#### `dbo.Products`
| Column | Type | Constraints |
|---|---|---|
| ProductId | INT | PK, IDENTITY(1,1) |
| Name | NVARCHAR(100) | NOT NULL |
| Category | NVARCHAR(50) | |
| Price | DECIMAL(10,2) | NOT NULL |
| Stock | INT | NOT NULL, DEFAULT 0 |
| CreatedAt | DATETIME | DEFAULT GETUTCDATE() |
| UpdatedAt | DATETIME | DEFAULT GETUTCDATE() |

All three tables have CDC enabled via `sp_cdc_enable_table`.

### Seed Data (`demo-debezium`)
- **Customers**: John Doe, Jane Smith, Bob Johnson (3 rows; inserted via `ddl-dml.sh`)
- **Orders**: 3 orders across customers 1 & 2
- **Products**: Laptop Pro 15, Wireless Mouse, Office Chair, Standing Desk, USB-C Hub (5 rows)

---

### Database: `demo-debezium-finance`

#### `dbo.Sales`
| Column | Type | Constraints |
|---|---|---|
| SaleId | INT | PK, IDENTITY(1,1) |
| ProductName | NVARCHAR(100) | NOT NULL |
| Quantity | INT | NOT NULL |
| UnitPrice | DECIMAL(10,2) | NOT NULL |
| TotalAmount | DECIMAL(12,2) | NOT NULL, DEFAULT 0 |
| SaleDate | DATETIME | DEFAULT GETUTCDATE() |
| Region | NVARCHAR(50) | |
| CreatedAt | DATETIME | DEFAULT GETUTCDATE() |

> **Note**: `TotalAmount` is a plain `DECIMAL` column (not a computed column). Using `AS (Quantity * UnitPrice) PERSISTED` fails with sqlcmd because `QUOTED_IDENTIFIER` is OFF by default in sqlcmd sessions. Use plain column definitions in sql-statements.ini; populate the value explicitly in the INSERT statement.

#### `dbo.Accounts`
| Column | Type | Constraints |
|---|---|---|
| AccountId | INT | PK, IDENTITY(1,1) |
| AccountName | NVARCHAR(100) | NOT NULL |
| AccountType | NVARCHAR(50) | NOT NULL |
| Balance | DECIMAL(15,2) | NOT NULL, DEFAULT 0.00 |
| Currency | NVARCHAR(3) | NOT NULL, DEFAULT 'USD' |
| IsActive | BIT | NOT NULL, DEFAULT 1 |
| CreatedAt | DATETIME | DEFAULT GETUTCDATE() |
| UpdatedAt | DATETIME | DEFAULT GETUTCDATE() |

Both tables have CDC enabled via `sp_cdc_enable_table`.

### Seed Data (`demo-debezium-finance`)
- **Sales**: 4 rows (Laptop Pro 15 ×3 North, Wireless Mouse ×10 South, Office Chair ×5 East, USB-C Hub ×20 West)
- **Accounts**: 4 rows (Operations Fund USD, Revenue Reserve USD, APAC Expenses INR, Payroll Account USD)

---

## 6. Connector Configuration

### Debezium SQL Server Source Connector
**File**: [config/connector-sqlserver.json](config/connector-sqlserver.json)  
**Registered name**: `sqlserver-connector` (= `${DB_SERVER_NAME}-connector`)

Key settings:
| Setting | Value | Notes |
|---|---|---|
| connector.class | io.debezium.connector.sqlserver.SqlServerConnector | |
| database.hostname | `${DB_HOSTNAME}` | SQL Server EC2 IP |
| database.port | `${DB_PORT}` | 1433 |
| database.names | `${DB_NAMES}` | comma-separated: `demo-debezium,demo-debezium-finance` |
| table.include.list | `${SOURCE_TABLE_LIST}` | **2-part `schema.table` format** — see note below |
| topic.prefix | `${DB_SERVER_NAME}` | `sqlserver` |
| snapshot.isolation.mode | `snapshot` | |
| incremental.snapshot.allow.schema.changes | `true` | |
| topic.prefix | `${DB_SERVER_NAME}` | `sqlserver` |
| schema.history topic | `schemahistory.sqlserver` | |

**Topic naming** (no RegexRouter): Debezium produces fully-qualified topic names in the form `<topic.prefix>.<db>.<schema>.<table>`, e.g. `sqlserver.demo-debezium.dbo.Customers`. This ensures each topic is globally unique — no collision possible even if the same table name exists in different databases or engines. All topics are clearly identifiable in Kafka UI.

**Important — `SOURCE_TABLE_LIST` vs `TABLE_LIST`:**  
`db-engines.ini` stores `TABLE_LIST` in 3-part format (`db.schema.table`, e.g. `demo-debezium.dbo.Customers`).  
Debezium 2.x in multi-database mode (`database.names`) requires `table.include.list` in **2-part `schema.table` format** (e.g. `dbo.Customers`).  
`register-connectors.sh` computes `SOURCE_TABLE_LIST` by stripping the leading `<db>.` prefix before substituting into the connector template:
```bash
SOURCE_TABLE_LIST=$(echo "$TABLE_LIST" | tr ',' '\n' | sed "s|^[^.]*\.||" | paste -sd ',' -)
```

### Confluent S3 Sink Connector
**File**: [config/s3-sink-connector-config.json](config/s3-sink-connector-config.json)  
**Registered name**: `s3-sink-sqlserver-<db>` (one per database, e.g. `s3-sink-sqlserver-demo-debezium`)

Key settings:
| Setting | Value | Notes |
|---|---|---|
| connector.class | io.confluent.connect.s3.S3SinkConnector | |
| s3.bucket.name | `${S3_BUCKET_NAME}` | |
| topics | `${SINK_TOPIC_LIST}` | bare table names (e.g. `Customers,Orders,Products`) |
| topics.dir | `${DB_SERVER_NAME}` | e.g. `sqlserver` — top-level engine grouping in S3 |
| format.class | JsonFormat | |
| flush.size | 1 | write to S3 after every message |
| rotate.interval.ms | 60000 | 60 s buffer |
| partitioner.class | TimeBasedPartitioner | |
| path.format | `'year'=YYYY/'month'=MM/'day'=dd` | |
| partition.duration.ms | `86400000` | **required** — daily partitions (86400000 ms = 24 h) |
| timestamp.extractor | RecordField | extracts timestamp from `ts_ms` field in payload |
| timestamp.field | `ts_ms` | |
| value.converter.schemas.enable | `true` | **required** — allows extractor to find `ts_ms` inside the `payload` object |
| credentials provider | InstanceProfileCredentialsProvider | uses EC2 IAM role |
| errors.deadletterqueue.topic.name | `dlq-s3-sink-${DB_NAME}` | per-database DLQ |

**`SINK_TOPIC_LIST`** is computed by `register-connectors.sh` per database: filters `TABLE_LIST` for the current DB then prepends `${DB_SERVER_NAME}.` to each entry, producing fully-qualified Debezium topic names (e.g. `sqlserver.demo-debezium.dbo.Customers`) that exactly match what the source connector publishes.

---

## 7. Environment Variables

### `.env` file (auto-created, gitignored)

| Variable | Created By | Used By | Description |
|---|---|---|---|
| `EC2_IP` | 2-create-ec2.sh | all SSH scripts | Public IP of Debezium EC2 instance |
| `INSTANCE_ID` | 2-create-ec2.sh | cleanup.sh | Debezium EC2 instance ID (i-xxxx) |
| `SG_ID` | 2-create-ec2.sh | cleanup.sh | Debezium security group ID (sg-xxxx) |
| `SQLSERVER_EC2_IP` | 1-create-ec2.sh | ddl-dml.sh, cleanup.sh | Public IP of SQL Server EC2 |
| `SQLSERVER_INSTANCE_ID` | 1-create-ec2.sh | sqlserver/cleanup.sh | SQL Server EC2 instance ID |
| `SQLSERVER_SG_ID` | 1-create-ec2.sh | sqlserver/cleanup.sh | SQL Server security group ID (sqlserver-sg) |
| `S3_BUCKET_NAME` | 1-create-s3-bucket.sh | redeploy, s3 connector | S3 bucket name (debezium-cdc-<timestamp>) |
| `AWS_DEFAULT_REGION` | shell env | all AWS CLI calls | AWS region (e.g., ap-south-1) |
| `DB_NAME` | .env (manual/deploy) | SQL exec, connectors | SQL Server database name |
| `DB_USERNAME` | .env (manual/deploy) | connector configs | SQL Server login (e.g., sa) |
| `SA_PASSWORD` | .env (manual/deploy) | docker-compose, SQL, connectors | SQL Server SA password |

### Shell Environment (required before any script)

| Variable | Source | Description |
|---|---|---|
| `AWS_ACCESS_KEY_ID` | shell/registry/~/.aws | IAM access key |
| `AWS_SECRET_ACCESS_KEY` | shell/registry/~/.aws | IAM secret key |
| `AWS_DEFAULT_REGION` | shell/registry/~/.aws | AWS region |

`login.sh` resolves credentials in order: shell vars → Windows registry → `~/.aws/credentials`.

---

## 8. Dependency Map

### Script → Script Dependencies
```
all.sh
  └─▶ 1-create-s3-bucket.sh   (writes .env: S3_BUCKET_NAME)
  └─▶ 2-create-ec2.sh          (writes .env: EC2_IP, INSTANCE_ID, SG_ID)
  └─▶ 3-deploy-containers.sh   (reads .env + sqlserver-tables.ini)
        └─▶ register-connectors.sh (runs on EC2 via SSH)

ddl-dml.sh
  ├── reads:  .env, config/sql-statements.ini
  ├── writes: config/sqlserver-tables.ini (appends new tables)
  └── executes SQL via: SSH → docker exec → sqlcmd on debezium-sqlserver

redeploy.sh
  ├── reads: .env, config/sqlserver-tables.ini
  ├── syncs: config/ → EC2 via SSH + tar
  └── calls: Kafka Connect REST API PUT /connectors/{name}/config

4-test.sh
  ├── reads: .env
  └── checks: Kafka UI (HTTP), Connect API (HTTP), S3 (aws s3 ls), SQL Server (SSH)

cleanup.sh
  ├── reads: .env
  └── calls: AWS CLI (terminate-instances, delete-security-group, s3 rb)

login.sh
  └── reads: Windows registry (HKCU\Environment) or shell env or ~/.aws/credentials
```

### Config → Config Dependencies
```
sqlserver-rds-connector-config.json
  ├── ${DB_USERNAME}    ← .env
  ├── ${SA_PASSWORD}    ← .env
  ├── ${DB_NAME}        ← .env
  └── ${DB_TABLE_LIST}  ← config/sqlserver-tables.ini

s3-sink-connector-config.json
  ├── ${S3_BUCKET_NAME} ← .env
  └── ${AWS_REGION}     ← .env (passed as AWS_REGION separately)

docker-compose.yml
  ├── ${SA_PASSWORD}         ← .env
  ├── ${AWS_ACCESS_KEY_ID}   ← shell env (optional, falls back to instance profile)
  ├── ${AWS_SECRET_ACCESS_KEY} ← shell env (optional)
  └── ${AWS_REGION}          ← shell env

sqlserver-tables.ini
  └── DB_TABLE_LIST         ← auto-updated by ddl-dml.sh when CREATE TABLE is run
```

### Full Dependency Graph
```
                    ┌─────────────┐
                    │  login.sh   │──▶ AWS creds in shell
                    └─────────────┘
                           │
              ┌────────────┼────────────┐
              ▼            ▼            ▼
  1-create-s3-bucket  2-create-ec2  (shell creds)
              │            │
              └────┬────────┘
                   ▼
        ┌──────────────────────┐
        │  .env file           │
        │  (EC2_IP, S3_BUCKET, │
        │   INSTANCE_ID, etc.) │
        └──────────────────────┘
                   │
         ┌─────────┴──────────────┐
         ▼                        ▼
3-deploy-containers          ddl-dml.sh
(first deploy only)               │
         │                   writes to:
         ▼                        ▼
  EC2: Docker starts    sqlserver-tables.ini
  + register-connectors.sh        │
                                  │
                            redeploy.sh  ◄── config/ files
                                  │
                                  ▼
                         Kafka Connect REST API
                         (PUT /connectors/{name}/config)
```

---

## 9. Kafka Topics & Data Flow

### Topic Naming
Debezium publishes fully-qualified topics using the pattern `<topic.prefix>.<db>.<schema>.<table>`:
```
sqlserver.demo-debezium.dbo.Customers
sqlserver.demo-debezium.dbo.Orders
sqlserver.demo-debezium.dbo.Products
sqlserver.demo-debezium-finance.dbo.Sales
sqlserver.demo-debezium-finance.dbo.Accounts
```

No RegexRouter is applied. Topic names are fully qualified and globally unique — no collision possible even if the same table name exists in different databases or engines. Each topic is unambiguously identifiable in Kafka UI.

The S3 sink connectors subscribe to these full topic names (`SINK_TOPIC_LIST` built by `register-connectors.sh`).

### Internal Kafka Topics
| Topic | Purpose |
|---|---|
| `debezium.config` | Kafka Connect config storage |
| `debezium.offsets` | Kafka Connect offset tracking |
| `debezium.status` | Kafka Connect status storage |
| `schemahistory.sqlserver` | Debezium schema history |
| `dlq-s3-sink-demo-debezium` | Dead letter queue for demo-debezium S3 sink |
| `dlq-s3-sink-demo-debezium-finance` | Dead letter queue for demo-debezium-finance S3 sink |

### S3 Output Structure
The S3 sink applies a `RegexRouter` transform (`topicToPath`) to split the fully-qualified topic name into path segments. `topics.dir` provides the engine-level prefix:

| Layer | Value |
|---|---|
| `topics.dir` | `sqlserver` (= `${DB_SERVER_NAME}`) |
| RegexRouter regex | `([^.]+)\.([^.]+)\.([^.]+)\.([^.]+)` |
| RegexRouter replacement | `$2/$3/$4` → `<database>/<schema>/<table>` |
| Final S3 path | `sqlserver/<database>/<schema>/<table>/year=YYYY/month=MM/day=dd/` |

```
s3://<S3_BUCKET_NAME>/
└── sqlserver/
    ├── demo-debezium/
    │   └── dbo/
    │       ├── Customers/year=YYYY/month=MM/day=dd/<offset>.json
    │       ├── Orders/year=YYYY/month=MM/day=dd/
    │       └── Products/year=YYYY/month=MM/day=dd/
    └── demo-debezium-finance/
        └── dbo/
            ├── Sales/year=YYYY/month=MM/day=dd/
            └── Accounts/year=YYYY/month=MM/day=dd/
```

The RegexRouter runs inside the S3 sink connector only — Kafka topic names remain fully qualified (`sqlserver.demo-debezium.dbo.Customers`).

Each JSON record contains the Debezium CDC envelope:
- `op`: operation type (`r`=read/snapshot, `c`=create, `u`=update, `d`=delete)
- `before`: row state before change (null for inserts)
- `after`: row state after change (null for deletes)
- `source`: metadata (server, db, schema, table, timestamp, lsn)
- `ts_ms`: event timestamp — used by `RecordField` extractor for time-based partitioning

---

## 10. Operational Workflows

> **Every session:** `source scripts/aws/login.sh` first.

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

## 11. Scripts Reference (Detailed)

### SQL Server Data Ingestion — `scripts/sqlserver/`

These scripts manage the **source database** and are run as a **pre-requisite** to the Debezium CDC pipeline. They are independent of the Kafka/Debezium stack.

#### `scripts/sqlserver/1-create-ec2.sh` — SQL Server EC2 Infrastructure (First-time only)
- Creates the SSH key pair `debezium-key` / `~/debezium-key.pem` (runs first, before Debezium EC2)
  — `scripts/aws/2-create-ec2.sh` reuses this key pair if it already exists
- Creates a dedicated `t2.micro` EC2 (`sqlserver` tag) with its own `sqlserver-sg` (ports 22, 1433)
- Installs Docker + 4 GB swap on the SQL Server EC2
- Runs SQL Server 2019 **Developer Edition** container (supports CDC; Express does not)
- Saves `SQLSERVER_EC2_IP`, `SQLSERVER_INSTANCE_ID`, `SQLSERVER_SG_ID` to `.env`
- Auto-updates `DB_HOSTNAME` in `config/db-engines.ini` to the new IP
- **Exits with error if EC2 already running** — not idempotent by design

#### `scripts/sqlserver/2-setup-databases.sh` — SQL Server Database Setup (Idempotent)
- Enables SQL Server Agent via `sp_configure 'Agent XPs'`
- For each DB in `DB_NAMES` of each `[engine.*]` section in `db-engines.ini`:
  `CREATE DATABASE` (IF NOT EXISTS), `SET ALLOW_SNAPSHOT_ISOLATION ON`, `EXEC sys.sp_cdc_enable_db`
- **Safe to re-run** — all SQL operations are guarded with IF NOT EXISTS / IF checks
- Re-run any time new databases are added to `DB_NAMES` in `db-engines.ini`
- Requires `SQLSERVER_EC2_IP` and `SA_PASSWORD` in `.env`

#### `scripts/sqlserver/setup-sqlserver.sh` — Convenience Wrapper
- Thin wrapper that calls `1-create-ec2.sh` then `2-setup-databases.sh` in sequence
- Kept for backward compatibility with existing documentation and muscle memory

#### `scripts/sqlserver/ddl-dml.sh` — SQL Data Ingestion (canonical location)
- Parses `config/sql-statements.ini` using `awk` (no Python dependency)
- Reads `[DDL.<engine>.<db>]` and `[DML.<engine>.<db>]` sections
- `||` separates multiple statements within a single key
- Validates `CREATE=` and `EXEC=` must both be set or both empty
- Builds a `.sql` temp file with `USE [DB_NAME]` header
- Executes via `ssh → docker exec → /opt/mssql-tools18/bin/sqlcmd`
- Auto-updates `TABLE_LIST` in `config/db-engines.ini` for any new `CREATE TABLE` statements
- Archives executed lines with timestamp comment in the ini file
- **`scripts/aws/ddl-dml.sh`** is a redirect stub that `exec`s this script — kept for backward compatibility

#### `scripts/sqlserver/cleanup.sh` — SQL Server Teardown
- Drops all configured databases (forces single-user mode, idempotent if DB not found)
- Clears `TABLE_LIST` in `config/db-engines.ini` for each engine
- Terminates the SQL Server EC2 (`SQLSERVER_INSTANCE_ID`) and waits for termination
- Deletes the `sqlserver-sg` security group (`SQLSERVER_SG_ID`)
- Requires interactive `yes` confirmation

---

### Debezium CDC Pipeline — `scripts/aws/` and `scripts/`

#### `scripts/aws/login.sh` — Credential Manager
- Must be **sourced** (`source login.sh`), not executed
- Credential resolution order: shell env → Windows registry (HKCU\Environment) → ~/.aws/credentials
- Verifies AWS credentials via `aws sts get-caller-identity`
- Prints caller identity on success

#### `scripts/aws/1-create-s3-bucket.sh`
- Generates bucket name: `debezium-cdc-$(date +%s)` (unique per run)
- Enables S3 versioning
- Writes `S3_BUCKET_NAME=<name>` to `.env`

#### `scripts/aws/2-create-ec2.sh`
- Creates security group `debezium-sg` with ingress rules: 22, 8080, 8083, 9092 (from 0.0.0.0/0)
- Creates key pair `debezium-key`, saves to `~/debezium-key.pem`
- Launches EC2 instance (Ubuntu, t3.large) with the key pair and security group
- Writes `EC2_IP`, `INSTANCE_ID`, `SG_ID` to `.env`

#### `scripts/aws/3-deploy-containers.sh` — First Deploy Only
- Requires `SQLSERVER_EC2_IP` in `.env` (fails early if `1-create-ec2.sh` has not been run)
- Reads `.env` and validates `config/db-engines.ini` exists
- SSHes to EC2, sets up 4 GB swap file
- Syncs project files via `tar | ssh` (excludes `.git` and `.env`)
- Writes `.env` to EC2 with `AWS_DEFAULT_REGION`
- Installs Docker via `apt-get`
- Runs `docker-compose up -d`
- Waits for SQL Server healthcheck (container health, not DB)
- Calls `register-connectors.sh` on EC2
- **Does NOT initialize SQL Server databases** — run `2-setup-databases.sh` after this
- **Exits with error if containers already running — use `redeploy.sh` instead**

#### `scripts/aws/redeploy.sh` — Connector Update
- Syncs `config/` and `scripts/` directories to EC2
- Calls `register-connectors.sh` on EC2 to re-register all connectors
- Use this when: updating connector config, adding new databases/tables, or adding a new engine
- **Does not restart containers** — preserves Kafka consumer offsets

#### `scripts/register-connectors.sh` — Connector Registration
- Runs on EC2 (called by `3-deploy-containers.sh` and `redeploy.sh`)
- Loops over all `[engine.*]` sections in `config/db-engines.ini`
- Registers one Debezium source connector per engine + one S3 sink connector per DB
- Uses `PUT` (not `POST`) so it creates-if-new OR updates-if-exists — idempotent
- Substitutes `db-engines.ini` values into `connector-<ENGINE_TYPE>.json` templates
- Use via `redeploy.sh` when **adding a new database engine connection**

#### `scripts/aws/cleanup.sh` — Resource Deletion
- Requires interactive confirmation (`yes`)
- Waits 30 seconds after EC2 termination before deleting security group
- Uses `aws s3 rb --force` to delete bucket with all contents

---

## 12. Config Files Reference (Detailed)

### `config/sql-statements.ini`

Format:
```ini
[DDL.<engine>.<db>]
CREATE=<sql>  (or multiple separated by ||)
EXEC=<sp_cdc_enable_table call>

[DML.<engine>.<db>]
INSERT=<sql>
UPDATE=<sql>
DELETE=<sql>
```

Rules:
- `CREATE=` and `EXEC=` must both be set or both empty
- Executed lines are auto-archived: `; Executed [YYYY-MM-DD HH:MM:SS] > <original line>`
- Empty values (`CREATE=`) are no-ops
- Comment lines start with `;` or `#`
- Section names include engine and DB: e.g. `[DDL.sqlserver.demo-debezium]`

### `config/db-engines.ini` — Single Source of Truth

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

- **Auto-updated** by `ddl-dml.sh` when new tables are created (`TABLE_LIST` key)
- Read by `register-connectors.sh`, `redeploy.sh`, `1-create-ec2.sh`, `2-setup-databases.sh`
- Feeds `table.include.list` in the Debezium connector config
- `DB_NAMES` supports comma-separated list for multi-database scenarios

### `config/connector-sqlserver.json`

Template variables (substituted at deploy time by `register-connectors.sh`):
- `${DB_SERVER_NAME}`, `${DB_HOSTNAME}`, `${DB_PORT}`, `${DB_NAMES}`, `${DB_SCHEMA}`
- `${SOURCE_TABLE_LIST}` — computed by `register-connectors.sh` from `TABLE_LIST` (2-part `schema.table` format, db prefix stripped)
- `${DB_USERNAME}`, `${SA_PASSWORD}` (from `.env`)

### `config/s3-sink-connector-config.json`

Template variables (substituted at deploy time by `register-connectors.sh`):
- `${S3_BUCKET_NAME}`, `${AWS_DEFAULT_REGION}`, `${DB_SERVER_NAME}`, `${DB_NAME}`, `${DB_SCHEMA}`
- `${SINK_TOPIC_LIST}` — computed by `register-connectors.sh` per DB (bare table names matching RegexRouter-renamed topics)

S3 path pattern: `s3://<bucket>/<DB_SERVER_NAME>/<database>/<schema>/<Table>/year=YYYY/month=MM/day=dd/`  
e.g. `s3://bucket/sqlserver/demo-debezium/dbo/Customers/year=YYYY/month=MM/day=dd/`  
Achieved via `topics.dir = "${DB_SERVER_NAME}"` + `RegexRouter` transform `$2/$3/$4` on the sink connector.

---

## 13. Security Notes

- **SA_PASSWORD** is stored in `.env` (gitignored) and passed to EC2 at deploy time
- **SSH key** (`~/debezium-key.pem`) is stored on local machine only — regenerated if missing
- **Security group** opens ports 22, 8080, 8083, 9092 to `0.0.0.0/0` — restrict in production
- **S3 bucket** is private (`s3.acl.canned: private`)
- **S3 credentials** on EC2 use EC2 Instance Profile (IAM role) — no static keys on EC2
- **AWS keys** in `docker-compose.yml` are optional overrides; EC2 instance role is preferred
- `.env` is gitignored and should never be committed

---

## 14. Troubleshooting

| Symptom | Likely Cause | Fix |
|---|---|---|
| `3-deploy-containers.sh` exits with error about containers running | Containers already up | Use `redeploy.sh` instead |
| Connector status `FAILED` | SQL Server not ready | Wait longer, check `docker logs debezium-sqlserver` |
| No messages in Kafka topic | CDC not enabled on table | Verify `sp_cdc_enable_table` was run |
| S3 not receiving data | S3 sink topic list mismatch | Check `topics` in registered connector matches actual Kafka topic names |
| `sqlcmd` path errors | Newer SQL Server image uses `mssql-tools18` | Use `/opt/mssql-tools18/bin/sqlcmd` |
| SSH fails | Wrong key or IP changed | Check `EC2_IP` in `.env`, verify `~/debezium-key.pem` exists |
| Windows CRLF errors | Line endings on scripts | `sed -i 's/\r//' <file>` |
| `ddl-dml.sh` warns "No active SQL statements" | All keys are empty | Add values to INSERT=, UPDATE=, DELETE=, or CREATE=/EXEC= in sql-statements.ini |
| `redeploy.sh` fails with connector error | db-engines.ini missing or malformed | Check `config/db-engines.ini` has all required keys for each `[engine.*]` section |
| SQL Server DB not found | 2-setup-databases.sh was not run | Run `bash scripts/sqlserver/2-setup-databases.sh` before `ddl-dml.sh` |

### Connector-Specific Bugs (fixed in current config)

The following bugs were all discovered during live deployment and have been corrected in the config files. They are documented here so they are not re-introduced.

#### Bug 1: Source connector reports "no changes will be captured" for all tables

**Root cause**: Debezium 2.x in multi-database mode (`database.names`) requires `table.include.list` entries in **2-part `schema.table` format** (e.g. `dbo.Customers`). Using the 3-part `db.schema.table` format (e.g. `demo-debezium.dbo.Customers`) causes Debezium to silently ignore all tables.

**Fix**: `register-connectors.sh` computes `SOURCE_TABLE_LIST` by stripping the `<db>.` prefix from each `TABLE_LIST` entry before substituting into `connector-sqlserver.json`:
```bash
SOURCE_TABLE_LIST=$(echo "$TABLE_LIST" | tr ',' '\n' | sed "s|^[^.]*\.||" | paste -sd ',' -)
```
`connector-sqlserver.json` uses `${SOURCE_TABLE_LIST}` (not `${TABLE_LIST}`).

*Do not change `table.include.list` back to 3-part format or add a `database.server.name` field.*

---

#### Bug 2: S3 sink FAILED — `partition.duration.ms` defaults to -1

**Root cause**: `TimeBasedPartitioner` requires an explicit positive `partition.duration.ms`. If this property is missing, the connector fails at startup with `partition.duration.ms=-1 is not valid`.

**Fix**: `s3-sink-connector-config.json` includes:
```json
"partition.duration.ms": "86400000"
```
(86400000 ms = 24 hours = daily partitions)

*Do not remove this field when editing the S3 sink connector config.*

---

#### Bug 3: S3 sink FAILED — `field 'ts_ms' does not exist`

**Root cause**: The `RecordField` timestamp extractor looks for `ts_ms` in the **top-level record**. Debezium wraps CDC data in a `{schema, payload}` envelope. With `value.converter.schemas.enable: false`, the converter strips the envelope and treats the `payload` object as the top-level record — but `ts_ms` is at the top of the envelope (alongside `payload`), not inside `payload`. So the extractor cannot find it.

**Fix**: `s3-sink-connector-config.json` sets:
```json
"value.converter.schemas.enable": true
```
With `schemas.enable: true`, the converter preserves the full `{schema, payload}` structure, and the `RecordField` extractor can locate `ts_ms` at the top level of the deserialized record.

*Do not set `value.converter.schemas.enable` to `false` when using `RecordField` timestamp extractor.*

---

#### Bug 4: S3 data lands at wrong path — `Customers/year=…` instead of `sqlserver/demo-debezium/dbo/Customers/year=…`

**Root cause**: `s3.prefix` is **not a valid** Confluent S3 Sink Connector 10.x property — it is silently ignored. The correct property to control the S3 key prefix is `topics.dir`.

**Fix**: `s3-sink-connector-config.json` uses:
```json
"topics.dir": "${DB_SERVER_NAME}",
"transforms": "topicToPath",
"transforms.topicToPath.type": "org.apache.kafka.connect.transforms.RegexRouter",
"transforms.topicToPath.regex": "([^.]+)\\.([^.]+)\\.([^.]+)\\.([^.]+)",
"transforms.topicToPath.replacement": "$2/$3/$4"
```
The `RegexRouter` strips the engine prefix and converts `sqlserver.demo-debezium.dbo.Customers` → `demo-debezium/dbo/Customers`, producing the final S3 path:
```
s3://bucket/sqlserver/demo-debezium/dbo/Customers/year=YYYY/month=MM/day=dd/
```
This transform runs inside the S3 sink only — Kafka topic names are unaffected.

*Do not use `s3.prefix` — it does nothing. Always use `topics.dir` + `RegexRouter` for path structure.*

---

#### Other: New table added but no CDC events appear in S3

**Root cause**: When you add a new table to an already-running Debezium connector (via `redeploy.sh`), Debezium reads from the current LSN position. Any rows inserted **before** the redeploy have already passed the LSN window and will not be captured by the streaming reader.

**Fix**: After running `redeploy.sh` to register the new table, delete and re-insert the seed data so the INSERT events fall within the new streaming window:
```sql
-- In sql-statements.ini [DML] section (as DELETE= then INSERT=):
DELETE FROM dbo.NewTable WHERE ...
INSERT INTO dbo.NewTable (...) VALUES (...)
```
Then run `bash scripts/sqlserver/ddl-dml.sh`.

---

#### Other: `ddl-dml.sh` fails with QUOTED_IDENTIFIER error for computed columns

**Root cause**: sqlcmd default session settings have `QUOTED_IDENTIFIER OFF`, which is required to be ON for creating persisted computed columns (`AS (expr) PERSISTED`).

**Fix**: Use a plain column type (e.g. `DECIMAL(12,2) NOT NULL DEFAULT 0`) instead of a computed column in `sql-statements.ini`. Populate the computed value explicitly in the INSERT statement.

---


---

*End of Knowledge Base*
