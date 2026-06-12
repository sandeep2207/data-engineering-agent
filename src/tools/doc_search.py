"""
Doc Search — RAG over Flink and Spark documentation snippets.
In production: embed docs into a vector store and do semantic search.
In this demo: keyword-based retrieval over curated doc snippets.
"""

DOC_SNIPPETS = {
    "flink": {
        "sliding window": """
PyFlink Sliding Windows:
    stream.key_by(lambda x: x['card_id'])
          .window(SlidingEventTimeWindows.of(Time.seconds(60), Time.seconds(10)))
          .process(MyWindowFunction())
Sliding windows overlap — each event appears in multiple windows.
Size=60s, Slide=10s → 6 windows per event.
""",
        "tumbling window": """
PyFlink Tumbling Windows:
    stream.key_by(lambda x: x['id'])
          .window(TumblingEventTimeWindows.of(Time.seconds(60)))
          .aggregate(MyAggregateFunction())
Non-overlapping fixed-size windows. Use when events must not span windows.
""",
        "watermark": """
PyFlink Watermarks:
    WatermarkStrategy
        .for_bounded_out_of_orderness(Duration.of_seconds(5))
        .with_timestamp_assigner(lambda event, _: event['ts_ms'])
Allows 5 seconds of late data before closing a window.
""",
        "kafka source": """
PyFlink Kafka Source:
    source = KafkaSource.builder()
        .set_bootstrap_servers("kafka:29092")
        .set_topics("my-topic")
        .set_group_id("my-consumer")
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    stream = env.from_source(source, watermark_strategy, "Kafka Source")
""",
        "process window function": """
PyFlink ProcessWindowFunction — full window access:
    class MyWindowFn(ProcessWindowFunction):
        def process(self, key, context, elements):
            items = list(elements)
            # full access to all elements in the window
            yield {"key": key, "count": len(items)}
Use when you need all elements. For incremental use AggregateFunction.
""",
    },
    "spark": {
        "rolling window": """
PySpark Rolling Window (last N seconds):
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window
    w = Window.partitionBy("card_id").orderBy(F.col("ts").cast("long")).rangeBetween(-3600, 0)
    df = df.withColumn("velocity_1h", F.count("*").over(w))
""",
        "kafka read": """
PySpark Structured Streaming from Kafka:
    df = spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "transactions")
        .load()
        .selectExpr("CAST(value AS STRING)")
""",
        "parquet write": """
PySpark write partitioned Parquet:
    df.write.mode("append").partitionBy("date").parquet("s3://bucket/path/")
For local: .parquet("data/output/")
""",
        "broadcast join": """
PySpark broadcast join for small lookup tables:
    from pyspark.sql.functions import broadcast
    result = large_df.join(broadcast(small_df), "key")
Use when one side is < 100MB. Avoids shuffle.
""",
    }
}


def search_docs(query: str, framework: str) -> dict:
    """Search documentation snippets for relevant patterns."""
    query_lower = query.lower()
    framework_docs = DOC_SNIPPETS.get(framework, {})

    results = []
    for topic, snippet in framework_docs.items():
        if any(word in query_lower for word in topic.split()):
            results.append({"topic": topic, "snippet": snippet.strip()})

    if not results:
        results = [{"topic": k, "snippet": v.strip()}
                   for k, v in list(framework_docs.items())[:2]]

    return {
        "framework": framework,
        "query": query,
        "results": results,
        "result_count": len(results),
    }
