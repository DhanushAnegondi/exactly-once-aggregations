import os
import sys
from collections.abc import Iterable, Iterator

from pyflink.common import Duration, Time, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import OutputTag, ProcessFunction, StreamExecutionEnvironment
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.datastream.window import TimeWindow, TumblingEventTimeWindows

from streamagg.timing import ALLOWED_LATENESS_MS, WATERMARK_BOUND_S
from streamagg.trade import (
    Agg,
    Trade,
    TradeError,
    fold,
    parse_trade,
    serialize_agg,
    serialize_trade,
    timestamp_ms,
)

LATE = OutputTag("late-trades", Types.PICKLED_BYTE_ARRAY())


class ParseTrade(ProcessFunction):
    def process_element(self, value: str, ctx: ProcessFunction.Context) -> Iterator[Trade]:
        trade = parse_trade(value)
        if ctx.timestamp() != timestamp_ms(trade):
            raise TradeError(f"trade {trade.trade_id}: record timestamp {ctx.timestamp()} != time {trade.time}")
        yield trade


class FoldWindow(ProcessWindowFunction):
    def process(
        self, key: str, context: ProcessWindowFunction.Context[TimeWindow], elements: Iterable[Trade]
    ) -> Iterator[Agg]:
        yield fold(elements)


def kafka_sink(bootstrap: str, topic: str, txn_prefix: str, txn_timeout_ms: str) -> KafkaSink:
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(bootstrap)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.EXACTLY_ONCE)
        .set_transactional_id_prefix(txn_prefix)
        .set_property("transaction.timeout.ms", txn_timeout_ms)
        .build()
    )


def main(prefix: str) -> None:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    txn_timeout_ms = os.environ.get("SINK_TXN_TIMEOUT_MS", "900000")
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    env.enable_checkpointing(int(os.environ.get("CHECKPOINT_INTERVAL_MS", "30000")))

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(bootstrap)
        .set_topics(f"{prefix}trades")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .set_property("isolation.level", "read_committed")
        .build()
    )
    watermarks = WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(WATERMARK_BOUND_S)).with_idleness(
        Duration.of_seconds(10)
    )
    aggs = (
        env.from_source(source, watermarks, "trades")
        .uid("src-trades")
        .process(ParseTrade())
        .uid("parse-trade")
        .key_by(lambda t: t.product_id, key_type=Types.STRING())
        .window(TumblingEventTimeWindows.of(Time.minutes(1)))
        .allowed_lateness(ALLOWED_LATENESS_MS)
        .side_output_late_data(LATE)
        .process(FoldWindow())
        .uid("win-agg-1m")
    )
    (
        aggs.map(serialize_agg, output_type=Types.STRING())
        .uid("to-json-agg")
        .sink_to(kafka_sink(bootstrap, f"{prefix}agg_1m", f"{prefix}streamagg-agg1m", txn_timeout_ms))
        .uid("sink-agg-1m")
    )
    (
        aggs.get_side_output(LATE)
        .map(serialize_trade, output_type=Types.STRING())
        .uid("to-json-late")
        .sink_to(kafka_sink(bootstrap, f"{prefix}trades_late", f"{prefix}streamagg-late", txn_timeout_ms))
        .uid("sink-trades-late")
    )
    env.execute(f"{prefix}streamagg")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "")
