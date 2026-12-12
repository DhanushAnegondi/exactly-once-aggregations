# Source cards: confluent-kafka Python client (PLAN.md M0.2)

Fetched 2026-12-12. Current release on PyPI: confluent-kafka 2.16.2 (released 2026-11-18, `requires_python >=3.9`).

Domain flag: `docs.confluent.io` and the librdkafka repo are the client's own docs, but they are not in the brief's allowed list and not in the `official-docs-only` table. The cards below that use them are marked `domain: PENDING allow-list`. The lead decides whether to add the row; until then treat them as provisional. The `kafka.apache.org` configs describe the Java client, not this client. The Python client's defaults differ (see P4, P5).

### P1 Current version and Python support
- claim: PyPI latest is 2.16.2, wheels from 2026-11-18, Python 3.9 and above. The Python API docs on docs.confluent.io are for 2.16.1 (one patch behind): cite them for API shape only.
- url: https://pypi.org/pypi/confluent-kafka/json
- version: 2.16.2
- fetched: 2026-12-12
- quote: "version":"2.16.2"
- url: https://pypi.org/pypi/confluent-kafka/json
- version: 2.16.2
- fetched: 2026-12-12
- quote: "requires_python":">=3.9"
- url: https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html
- version: confluent-kafka 2.16.1 documentation
- fetched: 2026-12-12
- quote: "confluent_kafka API — confluent-kafka 2.16.1 documentation"
- domain: PENDING allow-list (the PyPI card above is on an allowed domain)

### P2 Manual assign() and seek()
- claim: `Consumer.assign(partitions)` takes a list of `TopicPartition`, optionally with starting offsets, and starts consuming without group rebalancing. `seek(partition)` moves the position only for a partition that is already being consumed (after `assign()`); to set a starting offset for a partition not yet consumed, pass the offset in `assign()`. `group.id` must be set in the config.
- url: https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#confluent_kafka.Consumer.assign
- version: confluent-kafka 2.16.1 docs
- fetched: 2026-12-12
- quote: "Set the consumer partition assignment to the provided list of TopicPartition and start consuming."
- url: https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#confluent_kafka.Consumer.seek
- version: confluent-kafka 2.16.1 docs
- fetched: 2026-12-12
- quote: "seek() may only be used to update the consume offset of an actively consumed partition (i.e., after assign()), to set the starting offset of partition not being consumed instead pass the offset in an assign() call."
- url: https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#confluent_kafka.Consumer
- version: confluent-kafka 2.16.1 docs
- fetched: 2026-12-12
- quote: "At a minimum, group.id must be set and bootstrap.servers should be set."
- domain: PENDING allow-list

### P3 Configuration is a dict of librdkafka properties
- claim: Consumer and Producer take a config dict of librdkafka property names (the same names as Kafka's, with differences below).
- url: https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#kafka-client-configuration
- version: confluent-kafka 2.16.1 docs
- fetched: 2026-12-12
- quote: "Configuration of producer and consumer instances is performed by providing a dict of configuration properties to the instance constructor"
- domain: PENDING allow-list

### P4 enable.auto.commit=false and manual commit
- claim: With `enable.auto.commit` false the app calls `commit()` itself. Setting it false does not stop the consumer from fetching previously committed start offsets: to start somewhere else, pass explicit offsets to `assign()`. `close()` commits only if auto commit is on. `send_offsets_to_transaction` requires auto commit off.
- url: https://raw.githubusercontent.com/confluentinc/librdkafka/master/CONFIGURATION.md
- version: librdkafka master at fetch time (version bundled in confluent-kafka 2.16.2: unverified)
- fetched: 2026-12-12
- quote: "Note: setting this to false does not prevent the consumer from fetching previously committed start offsets. To circumvent this behaviour set specific start offsets per partition in the call to assign()."
- url: https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#confluent_kafka.Consumer.commit
- version: confluent-kafka 2.16.1 docs
- fetched: 2026-12-12
- quote: "Use this method to commit offsets if you have ‘enable.auto.commit’ set to False."
- url: https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#confluent_kafka.Producer.send_offsets_to_transaction
- version: confluent-kafka 2.16.1 docs
- fetched: 2026-12-12
- quote: "Note: The consumer must disable auto commits(set enable.auto.commit to false on the consumer)."
- domain: PENDING allow-list

### P5 isolation.level (Python default differs from the Java client)
- claim: In librdkafka, which the Python client wraps, `isolation.level` defaults to `read_committed`. The Java client default is `read_uncommitted` (K5 in kafka.md). Set it explicitly to avoid depending on either default. The Python API also has an `IsolationLevel` enum (`READ_UNCOMMITTED`, `READ_COMMITTED`) used by admin calls.
- url: https://raw.githubusercontent.com/confluentinc/librdkafka/master/CONFIGURATION.md
- version: librdkafka master at fetch time
- fetched: 2026-12-12
- quote: "isolation.level | C | read_uncommitted, read_committed | read_committed | high | Controls how to read messages written transactionally: read_committed - only return transactional messages which have been committed."
- domain: PENDING allow-list

### P6 Producer enable.idempotence (Python default differs from the Java client)
- claim: In librdkafka the default for `enable.idempotence` is `false` (Java client: true, K6). When enabled it forces `acks=all`, `retries=INT32_MAX`, `max.in.flight.requests.per.connection=5`, and instantiation fails if user config conflicts. `transactional.id` enables the transactional producer and fences zombie instances. `transaction.timeout.ms` defaults to 60000, and `init_transactions()` fails with `ERR_INVALID_TRANSACTION_TIMEOUT` when it exceeds the broker's `transaction.max.timeout.ms`.
- url: https://raw.githubusercontent.com/confluentinc/librdkafka/master/CONFIGURATION.md
- version: librdkafka master at fetch time
- fetched: 2026-12-12
- quote: "enable.idempotence | P | true, false | false | high | When set to true, the producer will ensure that messages are successfully produced exactly once and in the original produce order."
- url: same page
- version: librdkafka master at fetch time
- fetched: 2026-12-12
- quote: "Producer instantation will fail if user-supplied configuration is incompatible."
- url: same page
- version: librdkafka master at fetch time
- fetched: 2026-12-12
- quote: "and that any zombie instances are fenced off."
- url: same page
- version: librdkafka master at fetch time
- fetched: 2026-12-12
- quote: "the init_transactions() call will fail with ERR_INVALID_TRANSACTION_TIMEOUT."
- domain: PENDING allow-list

### P7 Not found in any source checked
- unverified: a Python-client code sample for "manual assign, seek to timestamp, read_committed, bounded replay". `Consumer.offsets_for_times` was not checked; look it up before relying on it.
- unverified: the docs.confluent.io `kafka-clients/python/current/` pages render client-side and returned no text; only the `platform/current` API reference (2.16.1) was readable.
