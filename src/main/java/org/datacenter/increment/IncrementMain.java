package org.datacenter.increment;

import static org.apache.spark.sql.functions.*;

import com.fasterxml.jackson.databind.ObjectMapper;

import com.google.common.base.Joiner;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaMetadata;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.apache.spark.sql.types.StructField;
import org.datacenter.AlterIcebergTableUtil;
import org.datacenter.ArgsModel;
import org.datacenter.EncoderUtil;
import org.datacenter.function.DecoderAvroFunction;
import org.datacenter.function.DecoderAvroWithKeyFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.*;

public class IncrementMain {

    private static final Logger log = LoggerFactory.getLogger(IncrementMain.class);

    public static void main(String[] args) throws RestClientException, IOException {

        // 初始化SparkSession，注意在.yarn()之后设置Hive支持
        SparkSession sparkSession =
                SparkSession.builder()
                        .appName("increment syc iceberg table")
                        //                        .master("local[*]")
                        .master("yarn")
                        .config(
                                "spark.sql.extensions",
                                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                        .config(
                                "spark.sql.catalog.iceberg",
                                "org.apache.iceberg.spark.SparkCatalog")
                        .config("spark.sql.catalog.iceberg.type", "hive")
                        .config(
                                "spark.sql.catalog.iceberg.uri",
                                "thrift://data26.bigdata.9f.cn:9083,thrift://data27.bigdata.9f.cn:9083,thrift://data28.bigdata.9f.cn:9083,thrift://data29.bigdata.9f.cn:9083,thrift://data30.bigdata.9f.cn:9083")
                        .enableHiveSupport()
                        .getOrCreate();

        List<String> strings = sparkSession.read().textFile(args[0]).collectAsList();
        StringBuilder jsonBuild = new StringBuilder();
        for (String string : strings) {
            jsonBuild.append(string);
        }
        String json = jsonBuild.toString();
        System.out.println("config json:\n" + json);
        ArgsModel argsModel = new ObjectMapper().readValue(json, ArgsModel.class);

        // 设置要消费的Kafka主题
        String kafkaTopic = argsModel.getSrcKafkaTopic();
        // 设置 Kafka 连接参数
        String kafkaBootstrapServers = argsModel.getKafkaBootstrapServers();

        // 从 Kafka 读取数据，消费从最早开始到当前时间的前一个小时的数据
        // 设置Kafka消费者参数
        Map<String, String> kafkaParams = new HashMap<>();
        kafkaParams.put("kafka.bootstrap.servers", kafkaBootstrapServers);
        kafkaParams.put("kafka.group.id", "test");
        kafkaParams.put("kafka.max.poll.records", "500000");

        kafkaParams.put("kafka.fetch.max.bytes", "134217728"); // 128MB
        kafkaParams.put("kafka.fetch.max.wait.ms", "5000"); // 5s
        kafkaParams.put("kafka.max.partition.fetch.bytes", "134217728"); // 128MB
        kafkaParams.put("enable.auto.commit", "true");
        kafkaParams.put("kafka.session.timeout.ms", "180000");
        kafkaParams.put("request.timeout.ms", "90000");

        long startTime = System.currentTimeMillis();

        // 假设schemaRegistryUrl是你的Schema Registry的URL
        String keySubject = kafkaTopic + "-key";
        String valueSubject = kafkaTopic + "-value";

        // 通常这里需要你使用HTTP客户端或者Schema Registry客户端去获取schema
        String schemaRegistryUrl = argsModel.getKafkaSchemaRegistryUrl();
        CachedSchemaRegistryClient schemaRegistryClient =
                new CachedSchemaRegistryClient(schemaRegistryUrl, 10);
        String keySchema = fetchSchemaFromRegistry(keySubject, schemaRegistryClient);
        String valueSchema = fetchSchemaFromRegistry(valueSubject, schemaRegistryClient);

        System.out.println();
        String beijingTime = argsModel.getKafkaMessageEndTimestamp();
        System.out.println("args:end kafka time:" + beijingTime);
        long endTimestamp = convertBeijingTimeToTimestamp(beijingTime);
        System.out.println("end kafka time:" + new Date(endTimestamp));
        // endTimestamp = startTimestamp + 24小时
        int timeInterval = argsModel.getTimeInterval();
        System.out.println("timeInterval.hours: " + timeInterval);
        long startTimestamp = endTimestamp - (1000L * 60 * 60 * timeInterval);
        System.out.println("start kafka time:" + new Date(startTimestamp));

        System.out.println();
        String targetTableName = argsModel.getTargetTableName();
        String fullTableName;
        if (targetTableName == null) {
            fullTableName =
                    "iceberg."
                            + argsModel.getTargetDatabase()
                            + ".syc_"
                            + kafkaTopic.replaceAll("\\.", "_");
        } else {
            fullTableName = "iceberg." + argsModel.getTargetDatabase() + "." + targetTableName;
        }

        System.out.println();
        // 删除可能重合存在的tags
        Map<String, Integer> tags = argsModel.getTags();
        for (String tagName : tags.keySet()) {
            String deleteTagsSql =
                    "ALTER TABLE " + fullTableName + " DROP TAG IF EXISTS " + tagName + " \n";
            sparkSession.sql(deleteTagsSql);
            System.out.println("Drop Tag: " + tagName);
        }

        System.out.println();
        // 创建Kafka数据源
        Dataset<Row> kafkaDataset =
                sparkSession
                        .read()
                        .format("kafka")
                        .options(kafkaParams)
                        .option("subscribe", kafkaTopic)
                        .option("maxOffsetsPerTrigger", 200000)
                        .option("failOnDataLoss", true)
                        .option("startingTimestamp", startTimestamp)
                        .option("endingTimestamp", endTimestamp)
                        .option("startingOffsetsByTimestampStrategy", "latest")
                        .load();
        //        kafkaDataset.show(20);
        //        kafkaDataset.orderBy(col("timestamp").desc()).show(20);
        //        kafkaDataset.orderBy(col("timestamp").asc()).show(20);

        // 定义窗口规范，partitionBy 按 id 和 category 分组，orderBy 按 timestamp 降序
        WindowSpec windowSpec = Window.partitionBy("key").orderBy(col("offset").desc());
        // 使用 row_number() 窗口函数为每个分组的数据行分配一个序号
        Dataset<Row> withRowNumber =
                kafkaDataset.withColumn("row_number", row_number().over(windowSpec));
        // 通过序号过滤每个分组内的最后一条记录（在这里，序号最大的记录）
        Dataset<Row> lastRecords =
                withRowNumber.filter(col("row_number").equalTo(1)).drop("row_number");

        Map<String, Object> converterConfig =
                new HashMap<String, Object>() {
                    {
                        put("schemas.enable", true);
                        put("value.converter", "io.confluent.connect.avro.AvroConverter");
                        put("schema.registry.url", schemaRegistryUrl);
                        put("missing.cache.size", 1000);
                        put("missing.id.cache.ttl.sec", 3600L);
                        put("missing.schema.cache.ttl.sec", 3600L);
                    }
                };

        Dataset<Row> deleteDecoderDataset =
                lastRecords
                        .filter(col("value").isNull())
                        .map(
                                new DecoderAvroWithKeyFunction(kafkaTopic, converterConfig),
                                EncoderUtil.buildRowEncoder(keySchema));

        // 暂时无法判定insert、update的定义为upsert，等跟全量数据匹配完成后进行区分。

        Dataset<Row> upsertDecoderDataset =
                lastRecords
                        .filter(col("value").isNotNull())
                        .map(
                                new DecoderAvroFunction(kafkaTopic, converterConfig, valueSchema),
                                EncoderUtil.buildRowEncoder(valueSchema));

        String temp_view_name = "upsert_iceberg_temp_view";
        Schema keyKafkaConnectSchema = EncoderUtil.getKafkaConnectSchema(keySchema);
        List<Field> keyFields = keyKafkaConnectSchema.fields();
        List<String> keyFieldNames = new ArrayList<>();
        for (Field keyField : keyFields) {
            keyFieldNames.add(keyField.name().toLowerCase());
        }
        StructField[] fields = upsertDecoderDataset.schema().fields();
        List<String> fieldNames = new ArrayList<>();
        for (StructField field : fields) {
            fieldNames.add(field.name());
        }

        //
        //
        //
        //
        //

        //        Dataset<Row> icebergTable =
        //                sparkSession
        //                        .read()
        //                        //                .option(SparkReadOptions.TAG,
        // "historical-snapshot")
        //                        .format("iceberg")
        //                        .load(fullTableName)
        //                        .select("accountId");
        //        //        icebergTable.show(10);
        //
        //        // 增量数据表中存在于全量数据表的记录，认定为是update
        //        Dataset<Row> updateIcebergDataset =
        //                upsertDecoderDataset
        //                        .alias("upsertDecoderDataset")
        //                        .join(
        //                                icebergTable.alias("icebergTable"),
        //                                col("upsertDecoderDataset.accountId")
        //                                        .equalTo(col("icebergTable.accountId")),
        //                                "inner")
        //                        .select("upsertDecoderDataset.*");
        //        updateIcebergDataset.createOrReplaceTempView("updateIcebergDataset");
        //        sparkSession.sql("CREATE TABLE iceberg.ods.syc_update_wk_wk_account USING iceberg
        // AS select * from updateIcebergDataset;");

        //
        //
        //
        //
        //

        deleteDecoderDataset = deleteDecoderDataset.withColumn("op", lit("D"));
        for (String fieldName : fieldNames) {
            if (!keyFieldNames.contains(fieldName)) {
                deleteDecoderDataset = deleteDecoderDataset.withColumn(fieldName, lit(null));
            }
        }

        System.out.println("deleteDecoderDataset count:" + deleteDecoderDataset.count());
        deleteDecoderDataset.show();

        upsertDecoderDataset = upsertDecoderDataset.withColumn("op", lit("U"));
        System.out.println("upsertDecoderDataset count:" + upsertDecoderDataset.count());
        upsertDecoderDataset.show();

        Dataset<Row> upsertDataset = deleteDecoderDataset.unionByName(upsertDecoderDataset);
        Map<String, Object> targetTableFields = argsModel.getTargetTableFields();
        if(targetTableFields!=null) {
            for (String fieldName : targetTableFields.keySet()) {
                fieldNames.add(fieldName);
                upsertDataset =
                        upsertDataset.withColumn(fieldName, lit(targetTableFields.get(fieldName)));
            }
        }

        upsertDataset.createOrReplaceTempView(temp_view_name);

        // 检查是否需要对iceberg表进行alter
        AlterIcebergTableUtil.checkAndAlterIcebergTable(
                sparkSession, fullTableName, temp_view_name);

        String mergeSql = buildMergeSql(fullTableName, temp_view_name, keyFieldNames, fieldNames);
        System.out.println("merge sql:\n" + mergeSql);
        sparkSession.sql(mergeSql);
        System.out.println();

        // 创建tags
        for (String tagName : tags.keySet()) {
            String createTagsSql =
                    "ALTER TABLE "
                            + fullTableName
                            + " CREATE TAG "
                            + tagName
                            + " RETAIN "
                            + tags.get(tagName)
                            + " days \n";
            sparkSession.sql(createTagsSql);
            System.out.println("create Tag: " + tagName);
        }

        // 停止SparkSession
        sparkSession.stop();

        log.info("");
        log.info("");
        log.info("");
        log.info("run time:{}ms", (System.currentTimeMillis() - startTime));
        log.info("");
        log.info("");
        log.info("");
    }

    private static String buildMergeSql(
            String full_table, String temp_view, List<String> keyNames, List<String> fieldNames) {

        StringBuilder upsert = new StringBuilder("UPDATE SET ");
        StringBuilder insert_pre = new StringBuilder("INSERT (");
        StringBuilder insert_after = new StringBuilder();

        List<String> upsertList = new ArrayList<>();
        List<String> insertPreList = new ArrayList<>();
        List<String> insertAfterList = new ArrayList<>();

        int size = fieldNames.size();
        for (int i = 0; i < size; i++) {
            String fieldName = fieldNames.get(i);
            if (!keyNames.contains(fieldName)) {
                upsertList.add("full_table." + fieldName + "=temp_view." + fieldName);
            }
            insertPreList.add(fieldName);
            insertAfterList.add("temp_view." + fieldName);
        }

        upsert.append(Joiner.on(",").join(upsertList));
        insert_pre.append(Joiner.on(",").join(insertPreList));
        insert_after.append(Joiner.on(",").join(insertAfterList));

        size = keyNames.size();
        StringBuilder keys = new StringBuilder("ON ");
        for (int i = 0; i < keyNames.size(); i++) {
            keys.append("full_table.")
                    .append(keyNames.get(i))
                    .append(" = temp_view.")
                    .append(keyNames.get(i));
            if (i < (size - 1)) {
                keys.append(" AND ");
            }
        }

        StringBuilder mergeSql =
                new StringBuilder("MERGE INTO ")
                        .append(full_table)
                        .append(" full_table\n" + "USING (select * from ")
                        .append(temp_view)
                        .append(") temp_view \n")
                        .append(keys)
                        .append("\n")
                        .append("WHEN MATCHED AND temp_view.op = 'D' THEN DELETE\n")
                        .append("WHEN MATCHED AND temp_view.op = 'U' THEN ");
        mergeSql.append(upsert).append("\n");
        mergeSql.append("WHEN NOT MATCHED and temp_view.op = 'U' THEN ");
        mergeSql.append(insert_pre).append(") values (").append(insert_after).append(")");
        return mergeSql.toString();
    }

    /**
     * 将北京时间转换为时间戳
     *
     * @param datetime 北京时间的字符串，格式应为 yyyy-MM-dd'T'HH:mm:ss.SSS
     * @return 时间戳
     */
    public static long convertBeijingTimeToTimestamp(String datetime) {
        SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS");
        dateFormat.setTimeZone(TimeZone.getTimeZone("GMT+8")); // 北京时间为GMT+8
        try {
            Date date = dateFormat.parse(datetime);
            return date.getTime();
        } catch (Exception e) {
            e.printStackTrace();
            return -1; // 解析错误时返回-1
        }
    }

    private static String fetchSchemaFromRegistry(
            String keySubject, SchemaRegistryClient schemaRegistryClient)
            throws IOException, RestClientException {
        SchemaMetadata latestSchemaMetadata =
                schemaRegistryClient.getLatestSchemaMetadata(keySubject);
        return latestSchemaMetadata.getSchema();
    }
}
