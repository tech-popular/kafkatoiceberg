package org.datacenter.function;

import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.Struct;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRow;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class DecoderAvroWithKeyFunction implements MapFunction<Row, Row> {

    private static final Logger log = LoggerFactory.getLogger(DecoderAvroWithKeyFunction.class);
    private final String topic;

    private SerializableAvroConverter keyAvroConverter;

    private final Map<String, Object> converterConfig;

    public DecoderAvroWithKeyFunction(String topic, Map<String, Object> converterConfig) {
        this.topic = topic;
        this.converterConfig = converterConfig;
    }

    @Override
    public Row call(Row row) throws Exception {

        return convertAndTransformToIcebergRecord(row);
    }

    private Row convertAndTransformToIcebergRecord(Row row) {

        if (keyAvroConverter == null) {
            keyAvroConverter = new SerializableAvroConverter();
            keyAvroConverter.configure(converterConfig, true);
        }

        List<Object> objectList = new ArrayList<>();
        objectList.add(row.getAs("timestamp"));

        SchemaAndValue valueAndSchema =
                keyAvroConverter.toConnectData(topic, new RecordHeaders(), row.getAs("key"));
        Struct value = (Struct) valueAndSchema.value();

        for (Field field : valueAndSchema.schema().fields()) {
            objectList.add(value.get(field));
        }

        return new GenericRow(objectList.toArray());
    }
}
