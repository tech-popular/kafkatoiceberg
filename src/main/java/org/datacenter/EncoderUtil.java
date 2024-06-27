package org.datacenter;

import io.confluent.connect.avro.AvroData;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.spark.sql.Encoder;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.encoders.RowEncoder;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.datacenter.function.SchemaTypeEnum;
import org.datacenter.function.SinkRecordTypeTransform;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class EncoderUtil {

    public static Encoder<Row> buildRowEncoder(String schemaStr) {

        // 解析从Schema Registry中获取的kafkaConnect Schema
        Schema connectSchema = EncoderUtil.getKafkaConnectSchema(schemaStr);

        // 转换Avro Schema为Spark SQL的StructType
        StructType structType = convertKafkaConnectSchemaToStructType(connectSchema);

        // 使用RowEncoder根据StructType构造Spark Row的Encoder
        return RowEncoder.apply(structType);
    }

    public static Schema getKafkaConnectSchema(String schemaString) {
        AvroData avroData = new AvroData(10);
        org.apache.avro.Schema.Parser parser = new org.apache.avro.Schema.Parser();
        org.apache.avro.Schema avroSchema = parser.parse(schemaString);
        return avroData.toConnectSchema(avroSchema);
    }

    public static Encoder<Row> buildDeleteRowEncoder(String schemaString) {
        // 解析从Schema Registry中获取的kafkaConnect Schema
        AvroData avroData = new AvroData(10);
        org.apache.avro.Schema.Parser parser = new org.apache.avro.Schema.Parser();
        org.apache.avro.Schema avroSchema = parser.parse(schemaString);
        Schema connectSchema = avroData.toConnectSchema(avroSchema);

        // 转换Avro Schema为Spark SQL的StructType
        StructType structType = convertKafkaConnectSchemaToStructType(connectSchema);

        // 使用RowEncoder根据StructType构造Spark Row的Encoder
        return RowEncoder.apply(structType);
    }

    /**
     * 这里需要实现kafkaConnect Schema到Spark SQL StructType的转换
     *
     * @param kafkaConnectSchema
     * @return
     */
    private static StructType convertKafkaConnectSchemaToStructType(Schema kafkaConnectSchema) {
        // 需要递归处理所有field，构建对应的DataType
        List<StructField> fields = new ArrayList<>();
        fields.add(DataTypes.createStructField("kafka_timestamp", DataTypes.TimestampType, true));
        for (Field field : kafkaConnectSchema.fields()) {
            DataType dataType = convertKafkaConnectTypeToSparkType(field.schema());
            StructField structField = DataTypes.createStructField(field.name().toLowerCase(), dataType, true);
            fields.add(structField);
        }
        return DataTypes.createStructType(fields);
    }

    /**
     * // 根据kafkaConnect Schema的field类型返回Spark SQL的DataType
     *
     * @param schema avro schema
     * @return DataType
     */
    private static DataType convertKafkaConnectTypeToSparkType(Schema schema) {
        // 如果schema是Union类型，取第一个非null的类型作为实际类型
        //        if (schema.type() == Schema.Type.STRUCT) {
        //            for (Field childSchema : schema.fields()) {
        //                if (childSchema.type() != Schema.Type.NULL) {
        //                    return convertKafkaConnectTypeToSparkType(childSchema);
        //                }
        //            }
        //        }
        String columnSchemaName = schema.name();
        Schema.Type columnType = schema.type();

        SchemaTypeEnum columnSchemaTypeEnum =
                SinkRecordTypeTransform.getSchemaType(columnType, columnSchemaName);

        // 对基本类型进行转换
        switch (columnSchemaTypeEnum) {
            case STRING:
            case ENUM:
            case TIME:
                return DataTypes.StringType;
            case SHORT:
                return DataTypes.ShortType;
            case INT:
                return DataTypes.IntegerType;
            case LONG:
                return DataTypes.LongType;
            case FLOAT:
                return DataTypes.FloatType;
            case DOUBLE:
                return DataTypes.DoubleType;
            case BOOLEAN:
                return DataTypes.BooleanType;
            case BYTES:
                return DataTypes.BinaryType;
            case DATE:
                return DataTypes.DateType;
            case DECIMAL:
                Map<String, String> parameters = schema.parameters();
                int precision = 16;
                String precisionStr = parameters.get("connect.decimal.precision");
                if (precisionStr != null && precisionStr.length() > 0) {
                    precision = Integer.parseInt(precisionStr);
                }
                int scale = 10;
                String scaleStr = parameters.get("scale");
                if (scaleStr != null && scaleStr.length() > 0) {
                    scale = Integer.parseInt(scaleStr);
                }
                return DataTypes.createDecimalType(precision, scale);

            case TIMESTAMP:
                return DataTypes.TimestampType;
            default:
                throw new IllegalArgumentException(
                        "Unsupported kafkaConnect Schema type: " + schema.type().getName());
        }
    }
}
