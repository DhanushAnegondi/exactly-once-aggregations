# Source cards: Apache Kafka (PLAN.md M0.2)

Fetched 2026-12-12. Latest release is 4.4.0 (Maven Central `kafka-clients` `<release>4.4.0</release>`; the docs site at `https://kafka.apache.org/44/` and the Docker page both say 4.4.0). Docs-only gaps are written `unverified`.

### K1 Docker image and tag
- claim: Official image is `apache/kafka`, JVM image available from 3.7.0, tag 4.4.0 exists on Docker Hub.
- url: https://kafka.apache.org/44/getting-started/docker/
- version: Kafka 4.4 docs
- fetched: 2026-12-12
- quote: "Docker images for the JVM based Apache Kafka can be found on Docker Hub and are available from version 3.7.0."
- url: https://hub.docker.com/v2/repositories/apache/kafka/tags?page_size=100&name=4.4.0
- version: Docker Hub apache/kafka
- fetched: 2026-12-12
- quote: "name":"4.4.0"

### K2 KRaft single node via env vars
- claim: Any broker config can be set as an env var with `KAFKA_` prefix and dots turned into underscores. Setting any override drops all the image defaults, so a single node must set the full KRaft combined-mode set: node id, process roles, listeners, advertised listeners, controller listener names, listener security protocol map, controller quorum voters, plus the three replication-factor settings below.
- url: https://hub.docker.com/r/apache/kafka (Docker Hub overview, fetched through https://hub.docker.com/v2/repositories/apache/kafka/)
- version: apache/kafka image overview (tag latest at fetch time; 4.4.0 is the newest release tag)
- fetched: 2026-12-12
- quote: "The environment variables must begin with KAFKA_, and any dots in broker configurations should be specified as underscores in the corresponding environment variable."
- url: same page
- version: same
- fetched: 2026-12-12
- quote: "if you are overriding any configuration, then none of the default configurations will be used."
- url: same page
- version: same
- fetched: 2026-12-12
- quote: "-e KAFKA_NODE_ID=1 \ -e KAFKA_PROCESS_ROLES=broker,controller \ -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \ -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \"
- url: same page
- version: same
- fetched: 2026-12-12
- quote: "-e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \ -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \ -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \ -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \"
- note: for clients outside Docker the page has an "External clients" section on advertised listeners; not quoted. Cluster id handling for the image: unverified (not checked).

### K3 Transaction log replication factor and min ISR (single broker)
- claim: Broker defaults are replication factor 3 and min ISR 2 for `__transaction_state`, so one broker must set both to 1 or transactional producers cannot initialize. Read-only configs (set at start).
- url: https://kafka.apache.org/44/configuration/broker-configs/#brokerconfigs_transaction.state.log.replication.factor
- version: Kafka 4.4
- fetched: 2026-12-12
- quote: "Internal topic creation will fail until the cluster size meets this replication factor requirement. Type:short Default:3"
- url: https://kafka.apache.org/44/configuration/broker-configs/#brokerconfigs_transaction.state.log.min.isr
- version: Kafka 4.4
- fetched: 2026-12-12
- quote: "The minimum number of replicas that must acknowledge a write to transaction topic in order to be considered successful. Type:int Default:2"
- url: https://kafka.apache.org/44/configuration/producer-configs/#producerconfigs_transactional.id
- version: Kafka 4.4
- fetched: 2026-12-12
- quote: "for development you can change this, by adjusting broker setting transaction.state.log.replication.factor."

### K4 transaction.max.timeout.ms (broker cap) vs producer transaction.timeout.ms
- claim: Broker cap defaults to 900000 ms (15 min). Producer default `transaction.timeout.ms` is 60000 ms (1 min). If the producer value exceeds the broker cap, `InitProducerId` fails with `InvalidTxnTimeoutException`. Derived (not quoted): the Flink sink timeout (F16 in flink.md) must stay at or below 15 min unless the broker cap is raised.
- url: https://kafka.apache.org/44/configuration/broker-configs/#brokerconfigs_transaction.max.timeout.ms
- version: Kafka 4.4
- fetched: 2026-12-12
- quote: "Default:900000 (15 minutes)"
- url: https://kafka.apache.org/44/configuration/producer-configs/#producerconfigs_transaction.timeout.ms
- version: Kafka 4.4
- fetched: 2026-12-12
- quote: "If this value is larger than the transaction.max.timeout.ms setting in the broker, the request will fail with a InvalidTxnTimeoutException error."
- url: same page
- version: Kafka 4.4
- fetched: 2026-12-12
- quote: "Default:60000 (1 minute)"

### K5 isolation.level and last stable offset
- claim: Consumer default is `read_uncommitted`. With `read_committed`, `poll()` returns only committed transactional messages, up to the LSO (the offset of the first open transaction, minus one). An open transaction therefore blocks later records, even from other producers, until it completes, so consumers cannot reach the high watermark while transactions are in flight. `seekToEnd` returns the LSO.
- url: https://kafka.apache.org/44/configuration/consumer-configs/#consumerconfigs_isolation.level
- version: Kafka 4.4
- fetched: 2026-12-12
- quote: "in read_committed mode, consumer.poll() will only return messages up to the last stable offset (LSO), which is the one less than the offset of the first open transaction."
- url: same page
- version: Kafka 4.4
- fetched: 2026-12-12
- quote: "any messages appearing after messages belonging to ongoing transactions will be withheld until the relevant transaction has been completed."
- url: same page
- version: Kafka 4.4
- fetched: 2026-12-12
- quote: "Further, when in read_committed the seekToEnd method will return the LSO"
- url: same page
- version: Kafka 4.4
- fetched: 2026-12-12
- quote: "Default:read_uncommitted"

### K6 Idempotent producer guarantees
- claim: Idempotence is on by default (since 3.0). The broker gives each producer an ID and dedups by sequence number, so internal retries cannot duplicate. It needs `acks=all`, `retries>0`, in-flight at most 5. The guarantee holds only within a single producer session, and application-level re-sends are not deduplicated.
- url: https://kafka.apache.org/44/configuration/producer-configs/#producerconfigs_enable.idempotence
- version: Kafka 4.4
- fetched: 2026-12-12
- quote: "Idempotence is enabled by default if no conflicting configurations are set."
- url: same page
- version: Kafka 4.4
- fetched: 2026-12-12
- quote: "enabling idempotence requires max.in.flight.requests.per.connection to be less than or equal to 5 (with message ordering preserved for any allowable value), retries to be greater than 0, and acks must be 'all'."
- url: https://kafka.apache.org/44/design/design/#message-delivery-semantics
- version: Kafka 4.4
- fetched: 2026-12-12
- quote: "the broker assigns each producer an ID and deduplicates messages using a sequence number that is sent by the producer along with every message."
- url: https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html
- version: Kafka 4.4.0 javadoc
- fetched: 2026-12-12
- quote: "the producer can only guarantee idempotence for messages sent within a single session."

### K7 Producer fencing by epoch
- claim: Each `transactional.id` maps to one active producer. A new instance with the same id bumps the epoch and fences the old one, which gets `ProducerFencedException` (or `InvalidProducerEpochException` for an old epoch). From 4.0 with the strengthened protocol the epoch is also bumped on every transaction.
- url: https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging
- version: KIP-98 (design record; the 4.4 docs below confirm current behaviour)
- fetched: 2026-12-12
- quote: "Bumps up the epoch of the PID, so that the any previous zombie instance of the producer is fenced off and cannot move forward with its transaction."
- url: https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html
- version: Kafka 4.4.0 javadoc
- fetched: 2026-12-12
- quote: "ProducerFencedException - if another producer with the same transactional.id is active"
- url: same page
- version: Kafka 4.4.0 javadoc
- fetched: 2026-12-12
- quote: "InvalidProducerEpochException - if the producer has attempted to produce with an old epoch"
- url: https://kafka.apache.org/44/operations/transaction-protocol/
- version: Kafka 4.4 docs
- fetched: 2026-12-12
- quote: "the producer epoch is bumped on every transaction to ensure every transaction includes the intended messages and duplicates are not written as part of the next transaction."

### K8 Consume-transform-produce settings
- claim: For exactly-once with plain clients the consumer needs `isolation.level=read_committed` and `enable.auto.commit=false`, the producer a `transactional.id`. Offsets are committed inside the transaction.
- url: https://kafka.apache.org/44/design/design/#using-transactions
- version: Kafka 4.4 docs
- fetched: 2026-12-12
- quote: "The consumer configuration must include isolation.level=read_committed and enable.auto.commit=false."
- url: https://kafka.apache.org/44/configuration/consumer-configs/#consumerconfigs_enable.auto.commit
- version: Kafka 4.4
- fetched: 2026-12-12
- quote: "If true the consumer's offset will be periodically committed in the background. Type:boolean Default:true"
