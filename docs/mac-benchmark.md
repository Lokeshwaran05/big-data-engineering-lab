# Benchmark on a Mac

For a MacBook Pro or Mac Studio with Apple silicon, 48 GB of memory and a 1 TB SSD. A Mac Studio
suits long runs better, because its cooling is made for them. Keep a MacBook Pro plugged in.

## What to run

Times are estimates for about 14 cores. They come from a 3-core M1 test machine, minus 30% because
more cores never help in full. That machine was twice as slow on another day, so file tests could take up to
twice as long.

| Test | Sizes | Free disk needed | Time, with three repeats |
|---|---|---|---|
| Files: group, join, sort | 100 million records | 20 GB | 4 minutes |
| Files: group, join, sort | 1 billion records | 200 GB | 40 minutes |
| Files: group, join, sort | 3 billion records | 600 GB | 2 hours |
| Files: group only | 10 billion records | 615 GB | 1 hour, one repeat |
| PostgreSQL | 1 and 10 million records | 10 GB | 15 minutes |
| Kafka backlog | 1 and 10 million events | 20 GB | 5 minutes |
| Kafka at a steady rate | 10,000 to 200,000 events a second | 20 GB | 10 minutes |
| API | 1 million records | none | 5 minutes |

A 1 TB SSD cannot hold a 1 TB test, because Spark also needs space for scratch files. The `files`
test refuses to start when the disk could fill up, and deletes its data at the end.

## Set up once

Install [Homebrew](https://brew.sh) and [Docker Desktop](https://www.docker.com), and give Docker
8 GB of memory. Then:

```bash
brew install git uv openjdk@21
echo 'export JAVA_HOME="$(brew --prefix openjdk@21)/libexec/openjdk.jdk/Contents/Home"' >> ~/.zshrc
source ~/.zshrc
git clone https://github.com/Lokeshwaran05/big-data-engineering-lab.git
cd big-data-engineering-lab
uv venv --python 3.12 && source .venv/bin/activate
uv pip install -e ".[all,dev,notebook]"
cp .env.example .env
```

Put a new password in `POSTGRES_PASSWORD` in `.env`. It only protects the test database below.

## Run

Close other programs first. `caffeinate -i` keeps the Mac awake. Start with a short check:

```bash
export PYSPARK_SUBMIT_ARGS="--driver-memory 24g pyspark-shell"
python -m benchmarks files --sizes 1m --repeats 1
```

**Files and API**

```bash
caffeinate -i python -m benchmarks files --sizes 100m,1b
caffeinate -i python -m benchmarks files --sizes 3b
caffeinate -i python -m benchmarks files --sizes 10b --only group --repeats 1
caffeinate -i python -m benchmarks api --sizes 1m
```

**PostgreSQL and Kafka**, which run in Docker:

```bash
docker run -d --name benchmark-postgres -p 127.0.0.1:5432:5432 --env-file .env postgres:17
caffeinate -i python -m benchmarks postgres --sizes 1m,10m
docker rm -f -v benchmark-postgres

docker compose up -d kafka
caffeinate -i python -m benchmarks backlog --sizes 1m,10m
caffeinate -i python -m benchmarks steady --sizes 10k,50k,100k,200k
docker compose rm -s -f -v kafka
```

**Several Spark workers on one Mac.** Each line uses 12 cores and 20 GB in total, split between 1, 2
and 4 workers:

```bash
export PYSPARK_SUBMIT_ARGS="--driver-memory 4g pyspark-shell"
SPARK_MASTER="local-cluster[1,12,20480]" python -m benchmarks files --sizes 100m
SPARK_MASTER="local-cluster[2,6,10240]" python -m benchmarks files --sizes 100m
SPARK_MASTER="local-cluster[4,3,5120]" python -m benchmarks files --sizes 100m
```

This shows what splitting the work costs. There is no network between the workers, so it does not
show how fast a real cluster is.

## Read the results

```bash
python -m benchmarks report
```

Every measurement is kept in `data/benchmark/results.duckdb`. A test passes if time grows in step
with the number of records. For `steady`, the Mac keeps up while `p99` and `catch_up` stay at a few
seconds.
