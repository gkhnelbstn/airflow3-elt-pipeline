# Airflow 3 pipeline with a quality gate

<p>
<picture><source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="docs/img/hero-tall-dark.svg"><source media="(max-width: 600px)" srcset="docs/img/hero-tall-light.svg"><source media="(prefers-color-scheme: dark)" srcset="docs/img/hero-wide-dark.svg"><img src="docs/img/hero-wide-light.svg" width="100%" alt="Two months of taxi trips reach a quality gate. The clean month passes and is published. The month with one in eight rows corrupted is stopped."></picture>
</p>

Airflow 3 runs a [PostgreSQL and dbt warehouse of New York taxi trips](https://github.com/gkhnelbstn/dbt-postgres-warehouse-demo). Each month is loaded, modelled and tested, and nothing is published until it passes the gate.

## I broke a month to see if it would stop

In a copy of June 2026, every eighth row got a zone that does not exist and a trip that ends before it starts. Both checks failed, the reports were not built and nothing was published. When the real file was loaded again, the gate passed.

![The blocked run in Airflow: both gate checks failed, and the tasks after them did not run](docs/blocked-run.png)

<details>
<summary>The same pipeline on a clean month</summary>

![A clean run in Airflow: every task is green](docs/green-run.png)

</details>

CI repeats this experiment from end to end on every push.

## How it works

```mermaid
flowchart LR
    I["Load the month"] -->|"raw tables<br/>updated"| M["Build the<br/>core models"]
    M --> G{"Quality gate<br/>dbt tests, and at least<br/>90% valid rows"}
    G -->|pass| A["Build the<br/>aggregates"]
    G -->|fail| X["Stop and alert"]
    A -->|"aggregates<br/>updated"| P["Publish"]
```

The load runs once a month. The other two DAGs do not follow the clock: each starts when the tables it reads have been updated. A failed check is not retried, because it is a finding about the data and not a glitch.

## Run it

You need Docker and about 2 GB of free memory.

```bash
cp .env.example .env    # then set AIRFLOW_JWT_SECRET and WAREHOUSE_PASSWORD
docker compose up -d --wait
```

Open <http://localhost:8080>, then unpause `publish_marts`, `dbt_warehouse` and `tlc_ingest`, in that order. There is no login; this is a local demo, not a production setup.

## Read more

- [Break a month yourself](docs/details.md#fault-injection-a-month-the-gate-must-block) and [load older months](docs/details.md#backfill)
- [Each step in detail](docs/details.md#how-it-works), with retries and alerts
- [Measurements](docs/details.md#measured) and [limits](docs/details.md#limits)

Data: NYC TLC trip records. Code: MIT.
