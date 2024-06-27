package org.datacenter.function;

import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.Struct;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRow;
import org.datacenter.EncoderUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class DecoderAvroFunction implements MapFunction<Row, Row> {

    private static final Logger log = LoggerFactory.getLogger(DecoderAvroFunction.class);
    private final String topic;

    private SerializableAvroConverter valueAvroConverter;

    private final Map<String, Object> converterConfig;

    private final String schemaString;
    private Schema kafkaConnectSchema;

    public DecoderAvroFunction(
            String topic, Map<String, Object> converterConfig, String schemaString) {
        this.topic = topic;
        this.converterConfig = converterConfig;
        this.schemaString = schemaString;
    }

    @Override
    public Row call(Row row) throws Exception {

        return convertAndTransformToIcebergRecord(row);
    }

    private Row convertAndTransformToIcebergRecord(Row row) throws Exception {

        if (valueAvroConverter == null) {
            valueAvroConverter = new SerializableAvroConverter();
            valueAvroConverter.configure(converterConfig, false);
        }

        if (this.kafkaConnectSchema == null) {
            this.kafkaConnectSchema = EncoderUtil.getKafkaConnectSchema(schemaString);
        }

        SchemaAndValue valueAndSchema =
                valueAvroConverter.toConnectData(topic, new RecordHeaders(), row.getAs("value"));
        Struct value = (Struct) valueAndSchema.value();

        List<Object> objectList = new ArrayList<>();
        objectList.add(row.getAs("timestamp"));
        for (Field field : kafkaConnectSchema.fields()) {

            extractedFieldValue(value, objectList, field);
        }

        return new GenericRow(objectList.toArray());
    }

    private static void extractedFieldValue(Struct value, List<Object> objectList, Field field)
            throws Exception {

        String columnName = field.name();
        String columnSchemaName = field.schema().name();
        Schema.Type columnType = field.schema().type();

        SchemaTypeEnum columnSchemaTypeEnum =
                SinkRecordTypeTransform.getSchemaType(columnType, columnSchemaName);

        switch (columnSchemaTypeEnum) {
            case BOOLEAN:
                Boolean booleanValue =
                        SinkRecordTypeTransform.getBoolean(
                                columnName, columnSchemaName, columnType, value);
                if (booleanValue != null) {
                    objectList.add(booleanValue);
                } else {
                    objectList.add(null);
                }
                break;
            case SHORT:
                Short shortValue =
                        SinkRecordTypeTransform.getShort(
                                columnName, columnSchemaName, columnType, value);
                if (shortValue != null) {
                    objectList.add(shortValue);
                } else {
                    objectList.add(null);
                }
                break;
            case INT:
                Integer intValue =
                        SinkRecordTypeTransform.getInt(
                                columnName, columnSchemaName, columnType, value);
                if (intValue != null) {
                    objectList.add(intValue);
                } else {
                    objectList.add(null);
                }
                break;
            case LONG:
                Long longValue =
                        SinkRecordTypeTransform.getLong(
                                columnName, columnSchemaName, columnType, value);
                if (longValue != null) {
                    objectList.add(longValue);
                } else {
                    objectList.add(null);
                }
                break;
            case FLOAT:
                Float floatValue =
                        SinkRecordTypeTransform.getFloat(
                                columnName, columnSchemaName, columnType, value);
                if (floatValue != null) {
                    objectList.add(floatValue);
                } else {
                    objectList.add(null);
                }
                break;
            case DOUBLE:
                Double doubleValue =
                        SinkRecordTypeTransform.getDouble(
                                columnName, columnSchemaName, columnType, value);
                if (doubleValue != null) {
                    objectList.add(doubleValue);
                } else {
                    objectList.add(null);
                }
                break;
            case STRING:
            case ENUM:
                String stringValue =
                        SinkRecordTypeTransform.getString(
                                columnName, columnSchemaName, columnType, value);
                if (stringValue != null) {
                    objectList.add(stringValue);
                } else {
                    objectList.add(null);
                }
                break;
            case BYTES:
                byte[] bytesValue =
                        SinkRecordTypeTransform.getBytes(
                                columnName, columnSchemaName, columnType, value);
                if (bytesValue != null) {
                    objectList.add(bytesValue);
                } else {
                    objectList.add(null);
                }
                break;
            case TIME:
                Time timeValue =
                        SinkRecordTypeTransform.getTime(
                                columnName, columnSchemaName, columnType, value);
                if (timeValue != null) {
                    objectList.add(timeValue.toString());
                } else {
                    objectList.add(null);
                }
                break;
            case DATE:
                Date dateValue =
                        SinkRecordTypeTransform.getDate(
                                columnName, columnSchemaName, columnType, value);
                if (dateValue != null) {
                    objectList.add(dateValue);
                } else {
                    objectList.add(null);
                }
                break;
            case TIMESTAMP:
                Timestamp timestampValue =
                        SinkRecordTypeTransform.getTimestamp(
                                columnName, columnSchemaName, columnType, value);

                if (timestampValue != null) {
                    OffsetDateTime offsetDateTime =
                            OffsetDateTime.ofInstant(
                                    timestampValue.toInstant(), ZoneId.systemDefault());
                    objectList.add(Timestamp.from(offsetDateTime.toInstant()));
                } else {
                    objectList.add(null);
                }
                break;
            case DECIMAL:
                BigDecimal decimalValue =
                        SinkRecordTypeTransform.getDecimal(
                                columnName, columnSchemaName, columnType, value);
                if (decimalValue != null) {
                    objectList.add(decimalValue);
                } else {
                    objectList.add(null);
                }
                break;
            default:
                throw new Exception(
                        "not match column type "
                                + ",columnName:"
                                + columnName
                                + ",columnSchemaName:"
                                + columnSchemaName
                                + ",columnType"
                                + columnType
                                + ",valueStruct:"
                                + value.toString());
        }
    }
}
