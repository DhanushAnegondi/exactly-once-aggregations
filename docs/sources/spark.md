# Source cards: Apache Spark 4.x Kafka batch source (PLAN.md M0.2)

Fetched 2026-12-12. Newest Spark is 4.3.0 (`/docs/latest/` title says "Spark 4.3.0"; Maven Central `spark-sql-kafka-0-10_2.13` `<release>4.3.0</release>`). The brief asks for the 4.0.x line: the 4.0.5 page (newest 4.0 patch on Maven Central) is cited below and the option text was compared with 4.3.0 (same names). Docs-only gaps are written `unverified`.

### S1 Package coordinates (Scala 2.13)
- claim: Artifact `org.apache.spark:spark-sql-kafka-0-10_2.13`, version equal to the Spark version. Add with `--packages` on `spark-submit` / `spark-shell` (also for PySpark). Maven Central has 4.0.0 to 4.0.5, 4.1.x, 4.2.x, 4.3.0.
- url: https://spark.apache.org/docs/4.0.5/streaming/structured-streaming-kafka-integration.html#deploying
- version: Spark 4.0.5
- fetched: 2026-12-12
- quote: "./bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5 ..."
- url: https://spark.apache.org/docs/4.0.5/streaming/structured-streaming-kafka-integration.html#linking
- version: Spark 4.0.5
- fetched: 2026-12-12
- quote: "artifactId = spark-sql-kafka-0-10_2.13"
- url: https://spark.apache.org/docs/latest/streaming/structured-streaming-kafka-integration.html#deploying
- version: Spark 4.3.0
- fetched: 2026-12-12
- quote: "./bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 ..."

### S2 Batch read from Kafka
- claim: `spark.read.format("kafka")` with `kafka.bootstrap.servers`, `subscribe`; defaults are earliest to latest. Offsets can be set per partition with `startingOffsets` / `endingOffsets` JSON (-2 earliest, -1 latest). For batch queries `latest` is not allowed as a starting offset. Ending offsets are exclusive, starting offsets inclusive.
- url: https://spark.apache.org/docs/4.0.5/streaming/structured-streaming-kafka-integration.html#creating-a-kafka-source-for-batch-queries
- version: Spark 4.0.5
- fetched: 2026-12-12
- quote: "Subscribe to 1 topic defaults to the earliest and latest offsets"
- url: same page
- version: Spark 4.0.5
- fetched: 2026-12-12
- quote: "Note: For batch queries, latest (either implicitly or by using -1 in json) is not allowed."
- url: same page
- version: Spark 4.0.5
- fetched: 2026-12-12
- quote: "For starting offsets, ingestion begins from the returned offset (inclusive), or follows startingOffsetsByTimestampStrategy in scenario 2. For ending offsets, ingestion stops at the returned offset (exclusive), or falls back to latest in scenario 2."

### S3 startingOffsetsByTimestamp / endingOffsetsByTimestamp
- claim: Both take JSON `{"topic":{"partition": timestampMs}}`. Starting offset applies to streaming and batch. Ending offset applies to batch only, and falls back to latest when Kafka has no matching offset. They take precedence over `startingOffsets` / `endingOffsets`. Also exist: `startingTimestamp` and `endingTimestamp` (one timestamp for all partitions), which take precedence over the by-timestamp options.
- url: https://spark.apache.org/docs/4.0.5/streaming/structured-streaming-kafka-integration.html#creating-a-kafka-source-for-batch-queries
- version: Spark 4.0.5
- fetched: 2026-12-12
- quote: "startingOffsetsByTimestamp takes precedence over startingOffsets."
- url: same page
- version: Spark 4.0.5
- fetched: 2026-12-12
- quote: "The end point when a batch query is ended, a json string specifying an ending timestamp for each TopicPartition."
- url: same page
- version: Spark 4.0.5
- fetched: 2026-12-12
- quote: "If Kafka doesn't return the matched offset, the offset will be set to latest."
- url: same page
- version: Spark 4.0.5
- fetched: 2026-12-12
- quote: "endingOffsetsByTimestamp takes precedence over endingOffsets."
- note: the page prints the JSON form as `{"topicA":{"0": 1000, "1": 1000}, "topicB": {"0": 2000, "1": 2000}}`.

### S4 kafka.isolation.level
- claim: The page does not name `isolation.level`. It says any Kafka consumer config can be passed through the `kafka.` option prefix and lists the params that cannot be set (`group.id`, `auto.offset.reset`, `key/value.deserializer`, `enable.auto.commit`, `interceptor.classes`). `isolation.level` is not in that list, so `.option("kafka.isolation.level", "read_committed")` follows from the passthrough rule, but the docs never state it for this source. Status: unverified as a documented option; confirm in a run (the oracle must show the committed-only counts).
- url: https://spark.apache.org/docs/4.0.5/streaming/structured-streaming-kafka-integration.html#kafka-specific-configurations
- version: Spark 4.0.5
- fetched: 2026-12-12
- quote: "Kafka’s own configurations can be set via DataStreamReader.option with kafka. prefix"
- url: same page
- version: Spark 4.0.5
- fetched: 2026-12-12
- quote: "Note that the following Kafka params cannot be set and the Kafka source or sink will throw an exception:"
- url: same page
- version: Spark 4.0.5
- fetched: 2026-12-12
- quote: "enable.auto.commit: Kafka source doesn’t commit any offset."

### S5 Official Docker image tags with Python
- claim: Docker Hub official image `spark` (also `apache/spark`) has Python tags such as `4.0.5-scala2.13-java17-python3-ubuntu` and `4.3.0-scala2.13-java21-python3-ubuntu`. `4.3.0-python3`, `4.3.0` and `latest` all point to the Java 21 + Python 3 Ubuntu image. The Python version inside the image is not stated on the overview: unverified (check with `python3 --version` in the image).
- url: https://hub.docker.com/v2/repositories/library/spark/tags?page_size=100&name=4.0.5
- version: Docker Hub official image spark, 4.0.5
- fetched: 2026-12-12
- quote: "4.0.5-scala2.13-java17-python3-ubuntu"
- url: https://hub.docker.com/v2/repositories/library/spark/
- version: Docker Hub official image spark (overview)
- fetched: 2026-12-12
- quote: "4.3.0-scala2.13-java21-python3-ubuntu, 4.3.0-java21-python3, 4.3.0-python3, 4.3.0, python3, latest"
