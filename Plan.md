# Final Deliverable Plan: F1 pipeline → Spark medallion lakehouse on GCS + BigQuery
 
Based on `main` @ `6e16dbb`, the project description, the W08 and W10 lecture decks
  
## 1. Target architecture
 
```text
OpenF1 API ─fetch─▶ RAW     gs://<bucket>/raw/<year>/<meeting>/<session>/*.json + _SUCCESS    files, as received
                    BRONZE  gs://<bucket>/bronze/<endpoint>   Delta Lake, typed, replaced per race           (Spark)
                    SILVER  gs://<bucket>/silver/<table>      Delta Lake, cleaned/conformed, per race         (Spark)
                    GOLD    BigQuery dataset `gold`           facts + dimensions + mart, per race, checked    (Spark → BigQuery)
Kestra (local Docker): check_source → find_race → fetch → bronze → silver → gold → validate
Terraform: bucket, BigQuery dataset, service account + IAM
```
 
Medallion mapping, as in issue #20 and the W08 slides:
 
| Layer | v0.2 (Postgres) | v1.0 |
|---|---|---|
| raw | `data/raw` JSON | `gs://…/raw` JSON |
| bronze | schema `raw` | Delta tables |
| silver | schema `staging` | Delta tables |
| gold | schemas `core` + `marts` | BigQuery `gold`, star schema |
 
---
 
## 2. Decisions
 
### 2.1 Decided
 
| Topic | Decision | Date |
|---|---|---|
| Engine | PySpark, `local[*]` in our pipeline image, started by Kestra. No cluster cost; peers can reproduce it | 19 Nov |
| Lake format | Delta Lake for bronze and silver | 19 Nov |
| Gold | Final stage in BigQuery (the brief requires curated BigQuery tables) | 19 Nov |
| `core` facts | Go to gold, together with the dimensions and the mart | 19 Nov |
| PostgreSQL | **Removed** from the pipeline in the final (final decision). v0.2 stays available as tag `v0.2.0` | 20 Nov |
| Processing grain | Every stage (bronze, silver, gold) works **per race** and only on new or changed races | 20 Nov |
| Validation | Write → audit → publish: each stage checks its output before the next stage or a reader sees it | 19 Nov |
| Reviewer profile | One race is enough to verify; the full backfill is optional | earlier |
| Kestra | Stays local in Docker Compose, with its own Postgres for metadata | – |
 
### 2.2 Still open
 
| # | Decision | Recommendation | Decide by |
|---|---|---|---|
| O1 | Version set: Spark, `delta-spark`, GCS connector, BigQuery connector, Java | One compatible, smoke-tested set (the Delta minor must match the Spark minor; connectors for the same Scala version) | with issue *Spark image* |
| O2 | GCP region | `europe-west6` (Zurich) or `EU`; bucket and dataset in the same location | with Terraform |
| O3 | Credentials | Service-account key outside the repo, mounted into the task containers via a Kestra secret/env; document ADC as the alternative. No keys in Terraform state | with Terraform |
| O4 | Terraform state | Local state, git-ignored, documented (a remote backend needs a bucket before Terraform exists) | with Terraform |
| O5 | Local development without GCP | Support `LAKE_URI=file://…` and a local Delta path for development and tests (cheap, the code is path-based). Gold still needs BigQuery | with issue *Spark image* |
| O6 | Gold write to BigQuery | Spark BigQuery connector: direct (Storage Write API) or indirect (via a temporary GCS prefix); choose after the smoke test | with issue *Gold facts* |
| O7 | Audit in bronze/silver | Check the DataFrame **before** the Delta write (simpler to explain) rather than write + `RESTORE` on failure | with issue *Bronze* |
| O8 | Bronze Delta partitioning | `year` (few, larger partitions) vs `session_key` (matches `replaceWhere`); decide by file sizes | with issue *Bronze* |
| O9 | Helper facts (`fct_neutralisation`, `fct_lap_position`) | Silver if only used to build other facts, gold if the strategist queries them | with issue *Gold facts* |
| O10 | Keys and history in the star schema | Natural vs surrogate keys; `driver_number` is not stable across seasons and drivers change teams (team on the fact, or SCD2) | after the modeling lecture |
| O11 | Partitioning and clustering per gold table | Facts partitioned by race date (month) or integer-range by season, clustered by circuit/driver; small tables clustered only | after the modeling lecture |
| O12 | Raw files byte for byte | Store `response.content` instead of `json.dumps(data)`, so "unchanged JSON" is literally true | with issue *Fetch → GCS* |
 
---
 
## 3. Weaknesses of v0.2 and how v1.0 fixes them
 
These belong in the README (evolution section) and are good defence material: problems we found and fixed ourselves.
 
| # | Weakness (verified) | Fix in v1.0 | Issue |
|---|---|---|---|
| **W1** | **Validation only at the end.** `validate` runs after `transform` committed, so a failed check leaves bad data **already published** to the strategist. Bronze problems surface only after silver and gold were built on them | Checks after every stage, **before** publishing (write → audit → publish), with severity error/warn and one report format; see §3.1 | Quality, Bronze, Silver, Gold facts |
| **W2** | **Gold dropped and recreated on every run** (`DROP SCHEMA … CASCADE` + rebuild of all materialized views). Tested on Postgres 16, 19 Nov: (a) every run recomputes all ~92 races to add one; (b) readers **block** until the commit (a query waited ~4 s of a 5 s transform). The README §6.3 claim "queries see the previous version" is wrong; (c) `CASCADE` silently deleted a view an analyst had built on the mart; (d) no record of what a run rebuilt | Gold as persistent BigQuery tables updated **per race**: bookmark `built_sessions`; only races with a newer bronze load are rebuilt (Delta `replaceWhere` in silver, `MERGE` or delete + insert in BigQuery gold); dimensions upserted with `MERGE`; definition changes need an explicit `--full-refresh`; each run logs the races it rebuilt. Readers keep the old version until the publish | Gold facts |
| **W3** | **Data is never checked again.** `fetch` skips any session with a `_SUCCESS` marker and any existing file, so a later correction by OpenF1 (a penalty decided after the Monday run, a data fix) never reaches the mart. Risk is low (Singapore 2026 was byte-identical 3 and 6 days later) but not zero | Each Monday, also **re-fetch the previous race**: download into temporary files, compare content hashes, and only if something changed replace the files and write a new `_SUCCESS`. The bookmarks then reload and rebuild that race automatically. Cloud Storage object versioning keeps the old version as evidence. About 30 extra requests (~1.5 min) per week. Optional later: a monthly audit flow over all races | Re-fetch |
| **W4** | **One bad race blocks everything.** `load` isolates races, but `transform` builds all races in one transaction: one duplicate on a model's key fails the whole transform, and because the bad race stays in bronze, **every later run fails too** until someone fixes it by hand. The W1 fix (checks before commit) would make this even stricter | Build and check gold **per race**: a race that fails its build or its checks is marked `failed` (with the error) in `built_sessions` and is not published; all other races are. The run ends visibly red/yellow with the race named, so nothing is skipped silently. A *code* bug (wrong key) still fails every race, and that's intended | Gold facts, Kestra |
 
### 3.1 Checks per stage (W1)
 
| Stage | Checks (error = blocks, warn = logged) |
|---|---|
| fetch | non-empty where required; `_SUCCESS` with row counts (exists) |
| bronze | rows = `_SUCCESS` counts (exists) · one row per key: laps (session, driver, lap), stints, pit · race has a result and a starting grid · compound in the known set · warn: drivers per race outside 18–22, grid shorter than the driver list |
| silver | value ranges after cleaning: speed 0–400, throttle 0–100, `n_gear` 0–8, tyre age ≥ 0 · every `gap_to_leader` parsed or a known "+N LAP" text · timestamps inside the session window |
| gold | one row per key in **every** gold table (Delta and BigQuery don't enforce primary keys) · lap → stint coverage ≥ 99 % · served penalties matched to pit records · race-outcome split adds up · every built race present in every fact and the mart |
| end (`validate`) | raw `_SUCCESS` vs bookmarks · `failed` races · report of all warnings. It only reports; the blocking checks run inside the stages |
 
---
 
## 4. Course coverage
 
| Topic | Status | Use |
|---|---|---|
| W1–W7: ingestion, Postgres, Docker, Kestra | covered | v0.2 (midterm) |
| **W08 Spark, Parquet, Delta Lake, medallion** | covered | core of v1.0: Spark driver/executors (all in one process in `local[*]`), lazy evaluation, Delta log/ACID/time travel, schema enforcement vs evolution, raw/bronze/silver/gold |
| W09 events / Kafka | covered | not used (batch, post-race use case; OpenF1 live data needs a paid plan) |
| **W10 incremental ingestion, checkpoints, MERGE** | covered | per-race incremental processing with bookmarks (like Auto Loader's checkpoint), `replaceWhere`/`MERGE`, late corrections (W3) |
| **Cloud Platforms & Infrastructure** (likely 26 Nov) | to come | GCP, IAM, GCS, Terraform |
| **Analytical Data Modeling & BigQuery** (likely 3 Dec) | to come | star schema, keys, grain, partitioning/clustering, BigQuery cost (O10, O11) |
 
 