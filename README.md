# big_data_fw

Repo for the Big Data labs, done on Onyxia with the `vscode-pyspark` service.
Labs completed: uv, S3, DuckDB, dbt, Spark RDD, Spark DataFrames, Polaris deployment, Polaris governance, Trino deployment, Trino gold layer and star schema.

## Lab 1 – uv

I set up a Python project with `uv` (src layout, dependencies locked in `uv.lock`). It exposes two commands that generate fake datasets:

```bash
uv run dataset-users -o csv > users.csv
uv run dataset-orders -o csv > orders.csv
```

## Lab 2 – S3

### Checklist

- [x] AWS profile configured from Onyxia, endpoint and bucket variables set
- [x] Bucket `user-m-valiente-ece` checked (SeaweedFS backend)
- [x] `s5cmd` installed in `~/.local/bin` with checksum verification
- [x] Upload, list (`aws s3` and `s5cmd`), download + `diff`, rename (`mv`), delete
- [x] Bucket policy blocking deletes in `bronze/` applied, checked with `get-bucket-policy`, then removed (`s3/policy.json`)
- [x] Cleanup of test objects and local files
- [x] `*.csv` added to `.gitignore`
- [x] ConfigMaps `datasets` and `s3-config`, Secret `s3-credentials` created
- [x] Job `k8s/job-upload-bronze.yaml` written and running (pods start, read the data and reach S3)
- [x] Final upload of `users.csv` and `orders.csv` to `bronze/`, done after the platform fix on October 12, 2026

### Issues

- **Onyxia quota**: at first the Job couldn't create any pod (`must specify limits.cpu`). I fixed it by adding `limits.cpu: 500m` to the YAML.
- **S3 server error**: uploads to my bucket failed with `InternalError` (500), a server-side error. I tested from the terminal, with s5cmd and from the Job, on different prefixes, even with a 6-byte file, while reads, deletes and bucket policies worked. I reported it to the teacher. The platform was fixed on October 12, 2026, and the upload to `bronze/` then worked.

### Questions

**Why a Secret and not a ConfigMap for the credentials?**
A ConfigMap is meant for non-sensitive config and is readable in plain text. A Secret is meant for sensitive data: access can be restricted and the values are hidden by default.

**What happens if the Job runs tomorrow?**
The credentials will have expired, so the Job will fail. In production, you would give the pod its own identity through its ServiceAccount, or use a secret manager like Vault that renews the credentials automatically.

**How to make it a daily ingestion?**
Turn the Job into a `CronJob` with a schedule like `"0 2 * * *"` (every day at 2am).

## Lab 3 – DuckDB

- Queried the bronze CSV files directly on S3 with `read_csv`, using the `s3_onyxia_connection` secret
- Loaded the `users` and `orders` tables in `analytics.duckdb`, data quality checks with `ANTI JOIN`
- Aggregations, joins, window functions (`QUALIFY`, moving average) and `PIVOT`
- Parquet export, footer metadata, Hive partitioning by `product` (only 1 of 6 files scanned)
- CSV vs Parquet comparison on a large dataset: Parquet only downloads the needed columns
- `orders-report` command using the DuckDB Python API with query parameters

```bash
uv run orders-report -p cookie
```

## Lab 4 – dbt

dbt project `lab_medallion` with the `dbt-duckdb` adapter, building the silver layer from the bronze CSV files.

- **Bronze**: `models/bronze/sources.yml`, the path is read from the `BRONZE_PATH` environment variable
- **Silver**: `stg_users` (typed, address split into street, city, state and zip code) and `stg_orders` (typed, deduplicated with `QUALIFY`)
- **Tests**: generic tests (`unique`, `not_null`, `accepted_values`, `relationships`) and 2 singular tests
- **Result**: `dbt build --select silver` gives `PASS=15 WARN=1 ERROR=0`
- **Docs**: generated with `dbt docs generate --static`
- **Export**: silver models exported as Parquet to `s3://user-m-valiente-ece/silver/dbt/`, with the same row count as the views (2829 orders)

```bash
cd lab_medallion
export BRONZE_PATH="s3://$LAB_BUCKET_NAME/bronze"
uv run dbt build --select silver
```

### Issues

- **Bronze layer before the fix**: while S3 uploads failed, I read the bronze CSV files from a local directory through `BRONZE_PATH`. After the fix, I switched it to S3 without changing the dbt code.
- **Expired DuckDB credentials**: after the fix, dbt failed with `403 InvalidAccessKeyId` because the DuckDB secret still held old credentials. I recreated `s3_onyxia_connection` from the `default` AWS profile.
- **`assert_orders_after_user_birth`**: 288 orders are placed before the user's birthdate, because Faker generates birthdates relative to today while orders are dated 2020. The test is set to `severity='warn'`.
- **`states` seed**: the `relationships` test from `state` to `ref('states')` was removed, since the lab never creates this seed.

## Lab: Spark RDD API

Details: [`lab-rdd/lab_rdd.md`](lab-rdd/lab_rdd.md)

- Read bronze `users.csv` and `orders.csv` with `sc.textFile` and observed partitions and lazy evaluation.
- Handled multiline addresses without a schema (101 lines for 50 users) and parsed orders by hand.
- Compared `reduceByKey` and `groupByKey`, deduplicated orders and joined them with users.
- Exercises: `aggregateByKey`, `leftOuterJoin` with an orphan order, DataFrame comparison, cache timing.

## Lab: Bronze to silver with Spark DataFrames

Same silver layer as the dbt lab, built with PySpark (DataFrame API and Spark SQL), written to S3 as Parquet and as Iceberg tables.

- **Session**: `SparkSession` in `local[*]` with the S3A connector (`TemporaryAWSCredentialsProvider`, path-style access) and an Iceberg catalog `lab` of type `hadoop` on `s3a://user-m-valiente-ece/warehouse`
- **Bronze**: `users.csv` and `orders.csv` read directly from S3 (`multiLine=True` for the 2-line addresses), cached
- **Silver**: `stg_users` (address split into street, city, state, zip code with `regexp_extract`, empty city replaced by `NULL`) and `stg_orders` (typed, deduplicated with `row_number()` over a window by `order_id`)
- **Parquet**: `s3://user-m-valiente-ece/silver/spark/{users,orders}.parquet/`
- **Iceberg**: tables `lab.silver.users` (50 rows) and `lab.silver.orders` (2829 rows, same count as dbt)
- **Git**: only the Iceberg metadata is committed (`warehouse/silver/*/metadata`), not the data files

```bash
pyspark --master local[*] --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0
```

### Issues

- **403 Forbidden from Spark** while the `aws` CLI worked: the S3A connector kept a cached `S3AFileSystem` built with expired credentials, even after `spark.stop()`. Fixed by restarting the JVM, reading fresh credentials and setting `spark.hadoop.fs.s3a.impl.disable.cache=true`.
- **Resources**: the service had 2 CPU / 2000Mi and Spark jobs got stuck. Recreated `vscode-pyspark` with the required limits `cpu: 4000m`, `memory: 4000Mi`.
- **Missing AWS profile** in the new service: used `aws s3 sync ... --endpoint-url "https://$AWS_S3_ENDPOINT"` with the environment credentials.



## Lab: Deploy Polaris with Helm (k8s)

Polaris (Iceberg REST catalog) and its PostgreSQL database deployed in my namespace with a Helm chart, as a prerequisite for the Polaris lab.

- **Resources**: `vscode-pyspark` patched with `kubectl patch` to `limits` 2000m / 2500Mi and `requests` 50m / 200Mi, to leave quota for Polaris
- **Helm chart** `polaris/deployment/`:
  - `Chart.yaml`: dependencies `polaris` 1.8.0 and `postgresql` 18.12.15 (Bitnami)
  - `values.yaml`: JDBC persistence on PostgreSQL, S3 credentials from a Secret, init container that bootstraps the `root` principal
  - `templates/bootstrap-job.yaml`: post-install Job that creates principals, roles and the catalog through the management API
  - `templates/polaris-db-secret.yaml`: database Secret with an auto-generated password
- **Kubernetes objects**: ConfigMap `polaris-config`, Secrets `polaris-credential` (root) and `polaris-s3` (S3 credentials)
- **Deployment**: `helm upgrade --install polaris polaris/deployment --wait` gives `STATUS: deployed`, and `/q/health` returns `UP`
- **Catalog**: `user-m-valiente-ece`, base location `s3://user-m-valiente-ece/warehouse/`
- **RBAC** created by the bootstrap Job:

| Principal | Principal role | Catalog role | Access |
|---|---|---|---|
| `dev` | `data_engineer` | `catalog_contributor` | manage content, metadata and access |
| `analyst` | `data_analyst` | `catalog_reader` | read tables and properties |

- **Credentials**: `dev` and `analyst` credentials extracted from the Job logs to `~/.polaris-credentials.env`, outside the repo and not committed

```bash
set -a; . /home/onyxia/.polaris-credentials.env; set +a
curl -s http://polaris-mgmt:8182/q/health
```

### Issues

- **Patch not applied**: `kubectl rollout status` stayed on `0 out of 1 new pods have been updated` because of the StatefulSet update strategy. Fixed by deleting the pod (`kubectl delete pod vscode-pyspark-228462-0`); the StatefulSet recreated it with the new limits and the volume was kept.
- **Missing AWS profile**: no `default` profile in the new service, so the `aws` CLI was used with `--endpoint-url "https://$AWS_S3_ENDPOINT"` and the environment credentials.

## Lab: Govern Iceberg tables with Polaris

Spark connected to the Polaris catalog through the Iceberg REST API, with two Spark catalogs in the same session: `lab` (Hadoop catalog of the Spark lab) and `polaris` (REST catalog, authenticated as `dev` or `analyst`).

- **Register**: `lab.silver.orders` registered in Polaris with `register_table` on `v1.metadata.json`. No file was written in the bucket, only a pointer in the Polaris database. Count through Polaris: 2829 orders.
- **Create as `dev`**: `polaris.silver.users` created from `lab.silver.users` (50 rows). Polaris wrote it under `warehouse/silver/users/` with its own naming (`00000-<uuid>.metadata.json`).
- **Schema change as `dev`**: `ALTER TABLE ... ADD COLUMN country` created a new metadata file `00001-<uuid>.metadata.json`, without rewriting any data file.
- **Read as `analyst`**: `SHOW TABLES` and `SELECT` work. `INSERT` and `ALTER TABLE` are denied with `ForbiddenException`, for example `not authorized for op ADD_TABLE_SCHEMA` through `data_analyst` → `catalog_reader`. No snapshot was created by the failed `INSERT`.
- **Git**: new Polaris metadata files of `silver/users` committed.
- **Cleanup**: `polaris.silver.users` dropped, `polaris.silver.orders` kept for the Trino lab.

### Issues

- **No `default` AWS profile**: `aws configure export-credentials --profile default` was skipped. The environment credentials of the service were used, with `--endpoint-url "https://$AWS_S3_ENDPOINT"` for the `aws` CLI.
- **Switching principal**: the PySpark shell was exited and relaunched to start a fresh session with the other credential.

## Lab: Deploy Trino with Helm (k8s)

Trino deployed in my namespace with a Helm chart and connected to the Polaris catalog, as a prerequisite for the Trino labs.

- **Resources**: `vscode-pyspark` patched to `limits` 2000m / 2000Mi and `requests` 200m / 400Mi, to leave quota for Trino
- **Helm chart** `trino/deployment/`: dependency `trino` 1.45.0, image `480`
- **Configuration** (`values.yaml`):
  - coordinator only (`workers: 0`, `includeCoordinator: true`), JVM heap 700M, pod limit 1Gi, 400MB per query
  - Iceberg catalog `lakehouse` on the Polaris REST API, authenticated with OAuth2 as the `dev` principal
  - S3 access through the native S3 file system (path-style, SeaweedFS endpoint)
  - no ingress: Trino is only reachable inside the namespace
- **Kubernetes objects**: Secret `trino-polaris-oauth` (`dev` credential), Secret `polaris-s3` (unchanged), ConfigMap `trino-polaris-config`
- **Deployment**: `helm upgrade --install trino ./trino/deployment --wait` gives `STATUS: deployed`, and `curl http://trino:8080/v1/info` returns `200 OK`

### Issues

- **Polaris credentials lost on pod restart**: `/home/onyxia` is not persistent, only `~/work` is. The file `.polaris-credentials.env` was backed up beforehand in `.secrets/` (ignored by Git) and restored after the restart.


## Lab: Silver to gold with Trino

Gold layer built with SQL in Trino, from the silver Iceberg tables exposed by Polaris (Trino catalog `lakehouse`, authenticated as `dev`).

- **Client**: `trino` and `pandas` added with `uv add`, queries run from `uv run python` through `trino.dbapi.connect`
- **Silver through Polaris**: `lakehouse.silver.orders` (2829 rows) and `lakehouse.silver.users` (50 rows), no orphan orders
- **Gold** (`CREATE TABLE AS SELECT`, Iceberg tables in the `gold` namespace of Polaris):
  - `orders_by_state_month`: orders, units and buyers per state and month
  - `top_products`: orders and units per product, ranked with `rank()`
  - `user_activity`: orders, units, first and last order per user (`LEFT JOIN`, 50 rows)
- **Validation**: totals of the gold tables equal to the silver layer (units, users, orders)

```bash
uv run python
```


## Lab: Star schema with Trino

Gold layer modeled as a star schema in Trino: one fact table and its dimensions, Iceberg tables in the `gold` namespace of Polaris.

| Table | Grain | Content |
|---|---|---|
| `fact_orders` | one order | `order_id`, `user_key`, `product_key`, `date_key`, `ordered_at`, `quantity` |
| `dim_user` | one user | surrogate key `user_key`, `user_id`, name, sex, birthdate, city, state, zip code |
| `dim_product` | one product | surrogate key `product_key`, product name |
| `dim_date` | one calendar day | `date_key` (`YYYYMMDD`), year, quarter, month, day of week, weekend flag |

- **Dimensions**: surrogate keys generated with `row_number()`; `dim_date` generated with `sequence()` and `UNNEST` between the first and last order
- **Fact table**: `LEFT JOIN` lookups of the keys, so an order without a matching dimension would be kept with a `NULL` key; `order_id` kept as a degenerate dimension
- **Row counts**: `dim_user` 50, `dim_product` 6, `fact_orders` 2829 (same as `silver.orders`)
- **Query**: `orders_by_state_month` rebuilt from the star only, without reading the silver layer
- **Validation**: same number of orders and units as the silver layer, and every fact row finds its 3 dimension rows
- **Git**: metadata of the 7 gold tables synced to `lab_trino/gold/` (data files excluded)

## Lab: Deploy Apache Hop Web (k8s)
- **VSCode service**: image `inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1` (Spark 4.1.1), container limits `cpu: 2`, `memory: 2000Mi`
- **Configuration files** in `lab_hop/`:
  - `server.xml`: Tomcat config with `RemoteIpValve` (`X-Forwarded-Proto`) so Hop Web keeps the HTTPS scheme behind the nginx Ingress
  - `hop-web.yaml`: PVC `hop-web-data` (1Gi), Deployment `hop-web` (`apache/hop-web:2.19.0`), Service and Ingress
- **Kubernetes objects**: ConfigMap `hop-web-server-xml`, Secret `hop-s3` (temporary AWS credentials, S3 endpoint and bucket, not versioned)
- **Deployment**: pod `hop-web` `Running` 1/1, PVC `Bound`, `https://hop-web-user-m-valiente-ece.lab.adm.adaltas.cloud/` redirects to `/ui` and returns `200 OK`
- **S3**: `orders.csv` and `users.csv` listed in `bronze/` and copied into the pod under `/home/hop/hop-project/data/bronze`

### Issues

- **`CSSException` in the pod logs**: the Hop Web CSS parser does not support some `box-shadow` rules, harmless

## Lab: Bronze to silver with Hop
- **Project**: `hop-project` (`/home/hop/hop-project`), environment `hop-project-development` with `LAB_BUCKET_NAME` and `AWS_S3_ENDPOINT`, versioned in `lab_hop/hop-project/`
- **S3 connection**: metadata `onyxia` (region `us-east-1`, default authentication, endpoint `https://${AWS_S3_ENDPOINT}`, path-style), so paths read `onyxia://<bucket>/...`
- **`silver-users.hpl`**: Text file input (breaks in enclosed fields) > String operations (trim, upper `sex`, lower `mail`) > Select values (`uuid` to `user_id`, `mail` to `email`) > Regex evaluation (`street`, `city`, `state`, `zip_code`) > Filter rows (`user_id` not null and `email` contains `@`), TRUE to `${DATA_ROOT}/silver/hop/users` (Parquet), FALSE to `${DATA_ROOT}/quarantine/users`
- **`silver-orders.hpl`**: provided pipeline, run after the users pipeline
- **Check with DuckDB**: users 50, with a city 44 (6 military addresses). Orders 2829, 8615 units, from `2020-01-01 00:02:17.891` to `2020-04-27 20:12:06.167`: the `orders.csv` of the bucket holds 2829 orders (not 5000 as in the statement), all kept, none in quarantine

### Questions
- **Why `Sort rows` before `Unique rows`?** `Unique rows` streams the rows and only compares each row with the previous one, so the duplicates of an `order_id` must be adjacent. Sorting by `order_id` then `ordered_at` descending also puts the most recent version first, the one that is kept. Spark does not need a global sort: `dropDuplicates` or a window `row_number()` partitioned by `order_id` and ordered by `ordered_at` desc shuffles the rows by key, then deduplicates inside each partition.
- **Users pipeline vs `stg_users`**: same rules (trim, case, renames, address split with one regex, validity filter) and same result (50 users, 44 with a city). Hop is a graphical row-by-row stream where each transform is a step, with the rejected rows routed to a quarantine file through the FALSE hop. Spark expresses the same steps as lazy DataFrame transformations, optimized and run in parallel on the cluster.

### Issues
- **Expired AWS credentials**: the `hop-s3` Secret holds temporary credentials. Once expired, the Text file input finds no file and the run ends with 0 rows and no error. Refresh the credentials, recreate the Secret, restart the pod and register the project again (`hop-conf.sh`)
- **DuckDB stored secret**: an old persistent S3 secret took precedence, solved with a secret scoped to the bucket in `init.sql`
