# UK Company Risk Streaming

![CI](https://github.com/abhiig0802/uk-company-risk-streaming/actions/workflows/ci.yml/badge.svg)

Reads live company changes from the Companies House streaming API, scores each change for risk and raises an alert when a company goes into liquidation or administration.

This is the real-time half of [uk-company-risk-lakehouse](https://github.com/abhiig0802/uk-company-risk-lakehouse). That project scores about 850,000 companies in a batch. This one watches the changes as they happen and compares them with the batch scores.

## How it works

```
Companies House streaming API
    |  src/producer.py
    v
Kafka topic company-changes (Redpanda in Docker, 3 partitions)
    |  src/consumer.py: score, drop duplicates, alert
    v
Parquet files + alerts.csv
    |
    |--> Azure Data Explorer free cluster (KQL)
    |--> Databricks: Bronze (Auto Loader) -> Silver -> Gold -> Power BI
```

| Step | File | What it does |
|---|---|---|
| Producer | `src/producer.py` | Reads the stream and sends each event to Kafka, keyed by company number. Saves the stream timepoint so a restart carries on where it stopped |
| Consumer | `src/consumer.py` | Scores each event with the same rules as the batch project, drops repeats by etag, writes Parquet every 30 seconds and appends alerts |
| KQL | `kql/setup.kql`, `kql/queries.kql` | Materialized view with the latest record per company, an alert function and the queries I used |
| Bronze | `databricks/bronze_stream_ucr.ipynb` | Auto Loader picks up only new files |
| Silver | `databricks/silver_stream_ucr.ipynb` | Removes repeats and keeps the latest change per company |
| Gold | `databricks/gold_stream_ucr.ipynb` | Joins the live changes to the batch scores to show whose risk went up or down |
| Dashboard | `powerbi/ucr-company-risk-streaming.pbix` | One page Power BI report |
| HDFS migration | `hadoop/`, `databricks/migrate_land_registry_ucr.ipynb` | Moves a Land Registry archive from HDFS into Databricks and checks nothing was lost |

The three Databricks notebooks run in order as one job.

![Streaming job](docs/stream_pipeline_run.png)

![Dashboard](docs/dashboard.png)

## Delivery and duplicates

- Kafka offsets are committed only after the Parquet file is written, so a crash means events are read again rather than lost (at least once).
- The stream can send the same change more than once, so the consumer and Silver both drop repeats by etag.
- The producer saves the stream timepoint every 10 seconds. When I restarted it, it carried on from the saved timepoint with no gap.

## Results

I ran the producer for 2,550 events, covering changes published between 11:32 and 11:41 on 23 December 2026.

| Measure | Value |
|---|---|
| Unique events | 2,487 |
| Companies changed | 2,449 |
| High risk | 867 (35%) |
| In liquidation, administration or receivership | 19 |
| Proposal to strike off | 931 |

Things I found:

- In the batch data 5.9% of companies were high risk. In the stream it was 35%. Almost all of these were companies with a proposal to strike off and overdue accounts, which Companies House seems to send out in bulk. That likely explains the two spikes of over 600 changes a minute.
- 302 of the live companies were also in the batch data (the batch only loaded one of the seven Companies House files). None of them moved up to high risk. Five moved down: two had their strike off cancelled and three filed their overdue accounts.
- Cardiff had the second most high risk companies. This is probably because Companies House can move a company's registered address to its own default address in Cardiff, so the address does not always show where the business is.
- Companies in liquidation cluster in a few towns such as Orpington, probably because the registered address changes to the liquidator's office.

## Risk score

Same rules as the batch project:

| Signal | Points |
|---|---|
| Liquidation, administration, receivership or voluntary arrangement | 60 |
| Proposal to strike off | 30 |
| Accounts overdue | 25 |
| Less than 2 years old | 10 |
| Dormant | 5 |

High is 50 or more, Medium is 25 to 49, Low is under 25. Dissolved companies are marked Closed. I chose these points myself. This is not a credit score.

## HDFS migration

The Land Registry 2024 file stands in for an old Hadoop archive. I loaded it into HDFS (one namenode and one datanode in Docker), exported it again and loaded it into Databricks.

| Check | HDFS | Databricks |
|---|---|---|
| SHA-256 of the file | matched the original | |
| Rows | 932,974 | 932,974 |
| Price total | 373,791,414,867 | 373,791,414,867 |
| Unique transaction ids | | 932,974 |

The notebook stops with an error if any of these do not match. The steps are in `hadoop/migration_steps.md`.

## Tests and CI

`tests/` checks the risk rules, that missing fields do not crash the consumer, that repeats are dropped and that the timepoint is saved and loaded. GitHub Actions runs ruff and pytest on every push.

## Problems I ran into

- When the consumer caught up on a backlog it wrote several files in the same second, and they overwrote each other. I added microseconds to the file name, reset the consumer group to the start and replayed the topic from Kafka. Nothing was lost.
- Columns that were empty in a batch were written as a null type, which would not match other files. The consumer now writes a fixed schema.
- The stream uses different status codes from the batch file (liquidation instead of Liquidation, and strike off is a separate status detail field), so the rules had to be mapped.
- The Microsoft Fabric trial was not available for my account, so I used free tools for each part.

## Running it

1. Start Kafka: `docker run -d --name redpanda -p 9092:9092 docker.redpanda.com/redpandadata/redpanda:latest redpanda start --mode dev-container --smp 1 --memory 1G --kafka-addr PLAINTEXT://0.0.0.0:9092 --advertise-kafka-addr PLAINTEXT://localhost:9092`
2. Create the topic: `docker exec redpanda rpk topic create company-changes -p 3`
3. `pip install -r requirements.txt`
4. Register a streaming API key with Companies House and set it as `CH_KEY`
5. Run `python src/consumer.py` in one window and `python src/producer.py 500` in another
6. Upload `data/events` to the Databricks volume and run the job

## What I would use on Azure or Fabric

| Part | Here | Azure | Fabric |
|---|---|---|---|
| Event broker | Kafka (Redpanda) | Event Hubs | Eventstream |
| Live queries | Azure Data Explorer free cluster | Azure Data Explorer | Eventhouse |
| Alerts | alerts.csv | Logic Apps | Activator |
| Storage | Databricks volume | ADLS Gen2 | OneLake Lakehouse |
| HDFS migration | Manual export and checks | AzCopy or ADF into ADLS | Data Factory or a OneLake shortcut |
| CI/CD | GitHub Actions | Azure DevOps pipelines | Git integration and deployment pipelines |

## What is missing

- The Parquet files are uploaded to Databricks by hand.
- Alerts go to a CSV file rather than an email or Teams message.
- Azure Data Explorer was loaded with the first 1,993 events only.

## Data

Companies House streaming API and free company data. Contains HM Land Registry data, Crown copyright and database right 2026, licensed under the Open Government Licence v3.0.
