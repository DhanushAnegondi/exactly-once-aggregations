# Source cards: Apache Flink / PyFlink (PLAN.md M0.2)

Fetched 2026-12-12. Pinned doc set: `https://nightlies.apache.org/flink/flink-docs-release-2.3/` (the `flink-docs-stable/` alias shows "v2.3.1" on the same date). Versions below say which release a card applies to.

Docs-only gaps are written `unverified`. Nothing here comes from memory.

## Version and install

### F1 Latest stable Flink is 2.3.1 (with PyFlink 2.3.1)
- claim: Flink 2.3.1 is the newest release on Maven Central and PyPI. The Flink 2.3 Docker docs install PyFlink 2.3.1. A `flink-docs-release-2.4/` directory exists on nightlies but there is no 2.4 artifact on Maven Central or PyPI, so 2.4 is not a release yet.
- url: https://repo1.maven.org/maven2/org/apache/flink/flink-core/maven-metadata.xml
- version: flink-core 2.3.1
- fetched: 2026-12-12
- quote: "<release>2.3.1</release>"
- url: https://pypi.org/pypi/apache-flink/2.3.1/json
- version: apache-flink 2.3.1 (uploaded 2026-12-04)
- fetched: 2026-12-12
- quote: "version":"2.3.1"
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/resource-providers/standalone/docker/#using-flink-python-on-docker
- version: Flink 2.3 docs (v2.3.1)
- fetched: 2026-12-12
- quote: "RUN pip3 install apache-flink==2.3.1"

### F2 Python versions PyFlink 2.3 supports: 3.9, 3.10, 3.11, 3.12
- claim: The PyFlink 2.3 install page lists four Python versions. The PyPI metadata says `requires_python >=3.9`, and the CLI page says "3.9+".
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/api/python/getting_started/installation.html
- version: PyFlink 2.3 docs (page header says 2.3.dev0)
- fetched: 2026-12-12
- quote: "Python version (3.9, 3.10, 3.11 or 3.12) is required for PyFlink."
- url: https://pypi.org/pypi/apache-flink/2.3.1/json
- version: apache-flink 2.3.1
- fetched: 2026-12-12
- quote: "requires_python":">=3.9"

### F3 Matching Kafka connector for Flink 2.3 is 5.1.0-2.3
- claim: The Flink 2.3 Kafka connector page pins `flink-connector-kafka` 5.1.0-2.3, which is also the newest on Maven Central. PyFlink jobs use the fat jar `flink-sql-connector-kafka` with the same version (the page's PyFlink download link points at that jar). `flink-connector-kafka-5.1.0-2.3` is built against flink 2.2.1 and kafka-clients 4.2.0 (parent pom), so it is labelled for the 2.3 line, not compiled on it. Whether it runs unchanged on 2.3.1 is claimed by the label and the docs, not tested here.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/#dependency
- version: Flink 2.3 docs; connector 5.1.0-2.3
- fetched: 2026-12-12
- quote: "<artifactId>flink-connector-kafka</artifactId> <version>5.1.0-2.3</version>"
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/#dependency
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "In order to use the in PyFlink jobs, the following dependencies are required:"
- url: https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/maven-metadata.xml
- version: flink-sql-connector-kafka latest
- fetched: 2026-12-12
- quote: "<release>5.1.0-2.3</release>"
- url: https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka-parent/5.1.0-2.3/flink-connector-kafka-parent-5.1.0-2.3.pom
- version: 5.1.0-2.3
- fetched: 2026-12-12
- quote: "<flink.version>2.2.1</flink.version> <kafka.version>4.2.0</kafka.version>"
- note: jar URL on Maven Central: `https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/flink-sql-connector-kafka-5.1.0-2.3.jar` (HTTP 200 checked; also linked by the docs page).

## Python DataStream API

### F4 KafkaSource builder in Python
- claim: Python builds a `KafkaSource` with `set_*` builder methods. `set_bounded` / `set_unbounded` take stopping offsets, and `KafkaOffsetsInitializer` gives `earliest()`, `latest()`, `committed_offsets()` and `timestamp(ms)`.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/#usage
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "source = KafkaSource.builder() \ .set_bootstrap_servers(brokers) \ .set_topics("input-topic") \ .set_group_id("my-group") \"
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/api/python/reference/pyflink.datastream/api/pyflink.datastream.connectors.kafka.KafkaSourceBuilder.html
- version: PyFlink 2.3 API
- fetched: 2026-12-12
- quote: "set_bounded(stopping_offsets_initializer)"
- note: timestamp-based starts: the connector page shows `.set_starting_offsets(KafkaOffsetsInitializer.timestamp(1657256176000))`.

### F5 Per-partition watermarks come from the source plus a WatermarkStrategy
- claim: Pass the strategy to `env.from_source(...)`. The Kafka source then generates watermarks per Kafka partition and merges them.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/event-time/generating_watermarks/#watermark-strategies-and-the-kafka-connector
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "watermarks are generated inside the Kafka consumer, per Kafka partition, and the per-partition watermarks are merged in the same way as watermarks are merged on stream shuffles."
- url: same page
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "stream = env.from_source( source=kafka_source, watermark_strategy=WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(20)), source_name="kafka_source")"

### F6 for_bounded_out_of_orderness, TimestampAssigner, Kafka record timestamps
- claim: `WatermarkStrategy.for_bounded_out_of_orderness(Duration...)` plus `.with_timestamp_assigner(...)` where the assigner subclasses `TimestampAssigner.extract_timestamp(value, record_timestamp)`. The assigner is optional. With Kafka the record timestamp is used. Timestamps and watermarks are epoch milliseconds.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/event-time/generating_watermarks/#watermark-strategies
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "class FirstElementTimestampAssigner(TimestampAssigner): def extract_timestamp(self, value, record_timestamp): return value[0] WatermarkStrategy \ .for_bounded_out_of_orderness(Duration.of_seconds(20)) \ .with_timestamp_assigner(FirstElementTimestampAssigner())"
- url: same page
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "Specifying a TimestampAssigner is optional and in most cases you don’t actually want to specify one. For example, when using Kafka or Kinesis you would get timestamps directly from the Kafka/Kinesis records."
- url: same page
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "Both timestamps and watermarks are specified as milliseconds since the Java epoch of 1970-01-01T00:00:00Z."
- note: `Duration` / `WatermarkStrategy` / `TimestampAssigner` Python import paths are not shown on these pages: unverified (the API reference has no WatermarkStrategy page under pyflink.datastream/api either).

### F7 with_idleness
- claim: `.with_idleness(Duration)` marks idle inputs so one silent partition does not hold back the watermark (the watermark is the minimum over parallel watermarks).
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/event-time/generating_watermarks/#dealing-with-idle-sources
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: ".for_bounded_out_of_orderness(Duration.of_seconds(20)) \ .with_idleness(Duration.of_minutes(1))"
- url: same page
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "the watermark will be held back, because it is computed as the minimum over all the different parallel watermarks."

### F8 key_by and TumblingEventTimeWindows
- claim: Python chain is `key_by(...)`, `.window(TumblingEventTimeWindows.of(Time.minutes(5)))`, then `.process(...)`. `of(size[, offset])` is the signature. The keyed Python window skeleton lists `.allowed_lateness`, `.side_output_late_data`, and `.reduce/aggregate/apply()`.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/windows/#processwindowfunction
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: ".key_by(lambda v: v[0]) \ .window(TumblingEventTimeWindows.of(Time.minutes(5))) \ .process(MyProcessWindowFunction())"
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/api/python/reference/pyflink.datastream/api/pyflink.datastream.window.TumblingEventTimeWindows.html
- version: PyFlink 2.3 API
- fetched: 2026-12-12
- quote: "of(size[, offset])"
- note: import path for `Time` / `TumblingEventTimeWindows` in Python is not stated on these pages: unverified.

### F9 allowed_lateness
- claim: Default is 0, only valid for event-time windows, and the Python API takes an int of milliseconds (`allowed_lateness(time_ms: int)`), although the windows page writes `<time>`.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/api/python/reference/pyflink.datastream/api/pyflink.datastream.data_stream.WindowedStream.allowed_lateness.html
- version: PyFlink 2.3 API
- fetched: 2026-12-12
- quote: "Elements that arrive behind the watermark by more than the specified time will be dropped. By default, the allowed lateness is 0."
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/windows/#allowed-lateness
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "By default, the allowed lateness is set to 0. That is, elements that arrive behind the watermark will be dropped."

### F10 side_output_late_data and get_side_output
- claim: Python: `OutputTag("late-data", type_info)`, `.side_output_late_data(tag)` on the windowed stream, then `result.get_side_output(tag)`. Late means the watermark passed window end plus allowed lateness.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/api/python/reference/pyflink.datastream/api/pyflink.datastream.data_stream.WindowedStream.side_output_late_data.html
- version: PyFlink 2.3 API (new in 1.16.0)
- fetched: 2026-12-12
- quote: "Data is considered late after the watermark has passed the end of the window plus the allowed lateness set using allowed_lateness()."
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/windows/#getting-late-data-as-a-side-output
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "late_output_tag = OutputTag("late-data", type_info)"
- url: same page
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "late_stream = result.get_side_output(late_output_tag)"

### F11 AggregateFunction + ProcessWindowFunction in Python
- claim: `WindowedStream.aggregate(aggregate_function, window_function=..., accumulator_type=..., output_type=...)`. `AggregateFunction` implements `create_accumulator`, `add`, `get_result`, `merge`. The window function then receives the single aggregated result.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/windows/#processwindowfunction-with-incremental-aggregation
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: ".aggregate(AverageAggregate(), window_function=MyProcessWindowFunction(), accumulator_type=Types.TUPLE([Types.LONG(), Types.LONG()]),"
- url: same page
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "def create_accumulator(self) -> Tuple[int, int]: return 0, 0"
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/api/python/reference/pyflink.datastream/api/pyflink.datastream.data_stream.WindowedStream.aggregate.html
- version: PyFlink 2.3 API
- fetched: 2026-12-12
- quote: "window_function – The window function."

### F12 Python ProcessWindowFunction.Context exposes window_state() (answer: yes, per docs)
- claim: The Python `ProcessWindowFunction.Context` documents `window()`, `current_processing_time()`, `current_watermark()`, `window_state()` and `global_state()`. Per-window state must be cleaned in `clear()`. Whether `window_state()` works when the window function is paired with `aggregate(...)` (incremental path) is not stated: unverified, needs a test.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/windows/#processwindowfunction
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "def window_state(self) -> KeyedStateStore: """ State accessor for per-key and per-window state."
- url: same page
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "If you use per-window state you have to ensure that you clean it up by implementing :func:`~ProcessWindowFunction.clear`."

### F13 uid()
- claim: `DataStream.uid(uid: str)` assigns a stable operator ID. It must be unique per job. Savepoint docs recommend always setting it.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/api/python/reference/pyflink.datastream/api/pyflink.datastream.data_stream.DataStream.uid.html
- version: PyFlink 2.3 API
- fetched: 2026-12-12
- quote: "The specified ID is used to assign the same operator ID across job submissions (for example when starting a job from a savepoint)."
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/savepoints/#assigning-operator-ids
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "It is highly recommended that you specify operator IDs via the uid(String) method."

### F14 Max parallelism (API) and key groups
- claim: `StreamExecutionEnvironment.set_max_parallelism(int)` (upper limit 32768) fixes the key-group count. Changing it on recovery breaks state compatibility.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/api/python/reference/pyflink.datastream/api/pyflink.datastream.stream_execution_environment.StreamExecutionEnvironment.set_max_parallelism.html
- version: PyFlink 2.3 API
- fetched: 2026-12-12
- quote: "The maximum degree of parallelism specifies the upper limit for dynamic scaling. It also defines the number of key groups used for partitioned state."
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/config/
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "Changing the value explicitly when recovery from original job will lead to state incompatibility. Must be less than or equal to 32768."

## Kafka sink (exactly once)

### F15 KafkaSink in Python: builder methods
- claim: Python `KafkaSink.builder()` has `set_bootstrap_servers`, `set_record_serializer`, `set_delivery_guarantee`, `set_transactional_id_prefix`, and `set_property(key, value)` ("Sets kafka producer config"), then `stream.sink_to(sink)`. The Python docs show only `DeliveryGuarantee.AT_LEAST_ONCE` in code. No Python code block with `EXACTLY_ONCE` plus `set_transactional_id_prefix(...)` exists on the pages: the call shape is inferred from the method list (unverified in a full example). The import path of `DeliveryGuarantee` is not shown on the page: unverified. `set_partitioner` is not supported in PyFlink.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/api/python/reference/pyflink.datastream/api/pyflink.datastream.connectors.kafka.KafkaSinkBuilder.html
- version: PyFlink 2.3 API
- fetched: 2026-12-12
- quote: "when using DeliveryGuarantee.EXACTLY_ONCE, one must set the transactional id prefix set_transactional_id_prefix()."
- url: same page
- version: PyFlink 2.3 API
- fetched: 2026-12-12
- quote: "set_property(key, value) Sets kafka producer config."
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/#kafka-sink
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: ".set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE) \ .build() stream.sink_to(sink)"
- url: same page
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "# set partitioner is not supported in PyFlink"

### F16 EXACTLY_ONCE semantics and the transaction timeout requirement
- claim: EXACTLY_ONCE writes in a Kafka transaction committed on checkpoint, needs checkpointing enabled, a `transactionalIdPrefix` unique per application on the cluster, and a producer `transaction.timeout.ms` larger than max checkpoint duration plus max restart duration. Otherwise Kafka expires the transaction and data is lost. Downstream readers need `isolation.level=read_committed`. See K4 for the broker cap (`transaction.max.timeout.ms`). Flink's own default for `transaction.timeout.ms` is not on the pages checked: unverified.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/#fault-tolerance
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "DeliveryGuarantee.EXACTLY_ONCE: In this mode, the KafkaSink will write all messages in a Kafka transaction that will be committed to Kafka on a checkpoint."
- url: same page
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "it is highly recommended to tweak Kafka transaction timeout (see Kafka producer transaction.timeout.ms)» maximum checkpoint duration + maximum restart duration or data loss may happen when Kafka expires an uncommitted transaction."
- url: same page
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "Please ensure that you use unique transactionalIdPrefix across your applications running on the same Kafka cluster such that multiple running jobs do not interfere in their transactions!"
- url: same page
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "For DeliveryGuarantee.AT_LEAST_ONCE and DeliveryGuarantee.EXACTLY_ONCE Flink’s checkpointing must be enabled."

### F17 ProducerFencedException after a transaction timeout
- claim: A sink restart after the broker timed out a transaction fails with `ProducerFencedException`.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/#producerfencedexception
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "the (producerId, epoch) will be fenced off after a transaction timeout and all of its pending transactions are aborted"

## Config keys (Flink 2.3)

Flink 2.x renamed keys. `state.checkpoints.dir` and `state.backend.incremental` do not appear on the 2.3 configuration page (searched the whole page text); use the `execution.checkpointing.*` keys below.

### F18 Config keys
- claim: `state.backend.type` accepts `hashmap`, `rocksdb`, `forst`.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/config/#checkpointing
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "Recognized shortcut names are 'hashmap', 'rocksdb' and 'forst'."
- claim: `execution.checkpointing.interval` enables periodic checkpoints when above 0.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/config/#checkpointing
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "execution.checkpointing.interval: The base interval setting. To enable checkpointing, you need to set this value larger than 0."
- claim: `execution.checkpointing.dir` is the checkpoint storage directory (URI). `execution.checkpointing.savepoint-dir` is the default savepoint directory.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/config/#checkpointing
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "execution.checkpointing.dir: The directory to write checkpoints to. This takes a path URI like s3://mybucket/flink-app/checkpoints or hdfs://namenode:port/flink/checkpoints."
- claim: `execution.checkpointing.incremental` (default false) enables incremental RocksDB checkpoints. RocksDB is the backend that supports them.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/state_backends/#incremental-checkpoints
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "Setting a default in your Flink configuration file: execution.checkpointing.incremental: true will enable incremental checkpoints, unless the application overrides this setting in the code."
- claim: `execution.checkpointing.externalized-checkpoint-retention` (default NO_EXTERNALIZED_CHECKPOINTS) with `RETAIN_ON_CANCELLATION` keeps checkpoints on cancel. Python: `env.get_checkpoint_config().set_externalized_checkpoint_retention(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION)` and `env.enable_checkpointing(ms)`.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/config/#checkpointing
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: ""RETAIN_ON_CANCELLATION": Checkpoint state is kept when the owning job is cancelled or fails."
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/checkpointing/
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "env.get_checkpoint_config().set_externalized_checkpoint_retention(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION)"
- claim: `execution.checkpointing.num-retained` defaults to 1. `execution.checkpointing.mode` defaults to EXACTLY_ONCE.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/config/#checkpointing
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "The maximum number of completed checkpoints to retain."
- claim: With checkpointing on, the default restart strategy is exponential-delay. `restart-strategy.type` takes `fixed-delay`, `failure-rate`, `exponential-delay`, `disable`. Fixed-delay keys: `restart-strategy.fixed-delay.attempts` (default 1) and `restart-strategy.fixed-delay.delay` (default 1 s).
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/config/#fault-tolerance
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "If checkpointing is disabled, the default value is disable. If checkpointing is enabled, the default value is exponential-delay"
- claim: `pipeline.max-parallelism` default -1.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/config/
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "The program-wide maximum parallelism used for operators which haven't specified a maximum parallelism."
- claim: restore keys: `execution.state-recovery.path`, `execution.state-recovery.claim-mode` (default NO_CLAIM), `execution.state-recovery.ignore-unclaimed-state` (default false).
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/config/
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "Allow to skip savepoint state that cannot be restored. Allow this if you removed an operator from your pipeline after the savepoint was triggered."

## REST API and metrics

### F19 REST endpoints
- claim: Checkpoint statistics: `GET /jobs/:jobid/checkpoints` (summary) and `GET /jobs/:jobid/checkpoints/details/:checkpointid` (per checkpoint). Watermarks: `GET /jobs/:jobid/vertices/:vertexid/watermarks`. Metric values: `GET /jobs/:jobid/vertices/:vertexid/subtasks/metrics?get=<name>&agg=min,max,sum,avg,skew`. Stop with savepoint: `POST /jobs/:jobid/stop` (verb not checked: unverified).
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/rest_api/
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "/jobs/:jobid/checkpoints Verb: GET Response code: 200 OK Returns checkpointing statistics for a job."
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/rest_api/
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "/jobs/:jobid/vertices/:vertexid/watermarks Verb: GET Response code: 200 OK Returns the watermarks for all subtasks of a task."
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/rest_api/
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "Provides access to aggregated subtask metrics."
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/rest_api/
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "Stops a job with a savepoint. Optionally, it can also emit a MAX_WATERMARK before taking the savepoint to flush out any state waiting for timers to fire."

### F20 Metric numLateRecordsDropped and watermark gauges
- claim: `numLateRecordsDropped` is a counter per operator/task. `currentInputWatermark` and `currentOutputWatermark` are gauges. The REST page lists the `get` query parameter but not how an operator metric id is spelled in `subtasks/metrics`: unverified (list ids via the endpoint without `get` first).
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/metrics/
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "numLateRecordsDropped The number of records this operator/task has dropped due to arriving late. Counter"
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/metrics/
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "The last watermark this operator/tasks has received (in milliseconds)."

## CLI

### F21 Run a Python job
- claim: `./bin/flink run --python <script>` (short `-py`). `--pyFiles` (`-pyfs`) adds files to PYTHONPATH. `--jarfile <jarFile>` uploads a jar. `--pyModule` (`-pym`) needs `--pyFiles`. Short `-j` for jars is not on the page: unverified (use `--jarfile`).
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/cli/#submitting-pyflink-jobs
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "$ ./bin/flink run --python examples/python/table/word_count.py"
- url: same page
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "Files specified in --pyFiles will be added to the PYTHONPATH and, therefore, available in the Python code."
- url: same page
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "JAR file specified in --jarfile will be uploaded to the cluster."
- url: same page
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "Python module with the program entry point. This option must be used in conjunction with --pyFiles."

### F22 Stop with savepoint, start from savepoint, allowNonRestoredState
- claim: `./bin/flink stop --savepointPath <dir> $JOB_ID` stops with a final savepoint. `--drain` emits MAX_WATERMARK (fires all event-time windows), so do not drain when you will resume the job. Resume with `run ... --fromSavepoint <path>`. `--allowNonRestoredState` skips state that no longer maps to an operator.
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/cli/#stopping-a-job-gracefully-creating-a-final-savepoint
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "We have to use --savepointPath to specify the savepoint folder if execution.checkpointing.savepoint-dir isn’t set."
- url: same page
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "If you want to resume the job at a later point in time, then do not drain the pipeline because it could lead to incorrect results when the job is resumed."
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/cli/#starting-a-job-from-a-savepoint
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "--fromSavepoint parameter which is used to refer to the state of the previously stopped job."
- url: same page
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "If you want to allow to skip savepoint state that cannot be restored with the new job you can set the --allowNonRestoredState flag."

## Docker

### F23 Official image tag for 2.3.1 and the documented way to add PyFlink
- claim: Docker Hub official image `flink` has tags `2.3.1`, `2.3.1-scala_2.12`, `2.3.1-java11|17|21`. The docs recommend explicit Flink+Scala tags. To add Python and PyFlink, build `FROM flink:2.3.1`, `apt-get install python3 python3-pip python3-dev`, `ln -s /usr/bin/python3 /usr/bin/python`, `pip3 install apache-flink==2.3.1`. The Python version this gives (3.9 to 3.12 needed) depends on the base OS and is not stated on the page: unverified (check with `python3 --version` in the built image).
- url: https://hub.docker.com/v2/repositories/library/flink/tags?page_size=100&name=2.3.1
- version: Docker Hub official image `flink`, tags updated 2026-12-07
- fetched: 2026-12-12
- quote: "2.3.1-scala_2.12"
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/resource-providers/standalone/docker/#using-flink-python-on-docker
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "FROM flink:2.3.1 # install python3 and pip3 RUN apt-get update -y && \ apt-get install -y python3 python3-pip python3-dev && rm -rf /var/lib/apt/lists/* RUN ln -s /usr/bin/python3 /usr/bin/python"
- url: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/resource-providers/standalone/docker/#image-tags
- version: Flink 2.3 docs
- fetched: 2026-12-12
- quote: "We recommend using the official images on Docker Hub, as they are reviewed by Docker."
