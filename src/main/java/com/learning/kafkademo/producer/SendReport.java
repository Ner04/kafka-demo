package com.learning.kafkademo.producer;

import org.springframework.kafka.support.SendResult;

/**
 * What the broker tells you after a successful write, flattened for the REST API.
 *
 * <p>{@code partition} and {@code offset} are assigned <b>by the leader broker</b>, not by the
 * producer. The offset is simply the position in that partition's log — it is monotonically
 * increasing per partition and means nothing across partitions. There is no such thing as
 * "offset 5 of the topic".
 */
public record SendReport(
        String topic,
        int partition,
        long offset,
        String key,
        long brokerTimestamp,
        long serializedValueSize,
        long latencyMs,
        String note) {

    public static SendReport from(SendResult<String, Object> result, long latencyMs, String note) {
        var md = result.getRecordMetadata();
        Object key = result.getProducerRecord().key();
        return new SendReport(
                md.topic(),
                md.partition(),
                md.offset(),
                key == null ? null : key.toString(),
                md.timestamp(),
                md.serializedValueSize(),
                latencyMs,
                note);
    }
}
