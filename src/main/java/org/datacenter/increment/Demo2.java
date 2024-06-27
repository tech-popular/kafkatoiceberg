package org.datacenter.increment;

import static org.apache.spark.sql.functions.*;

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
import org.datacenter.EncoderUtil;
import org.datacenter.function.DecoderAvroFunction;
import org.datacenter.function.DecoderAvroWithKeyFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.*;

public class Demo2 {

    private static final Logger log = LoggerFactory.getLogger(Demo2.class);

    public static void main(String[] args) throws RestClientException, IOException {

        // 初始化SparkSession，注意在.yarn()之后设置Hive支持
        SparkSession sparkSession =
                SparkSession.builder()
                        .appName("Spark SQL Example")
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

        // 设置要消费的Kafka主题
        String kafkaTopic = "db12005.cf_db_user.wk_account";
        // 设置 Kafka 连接参数
        String kafkaBootstrapServers =
                "data31.bigdata.9f.cn:9092,data32.bigdata.9f.cn:9092, data33.bigdata.9f.cn:9092,data34.bigdata.9f.cn:9092,data35.bigdata.9f.cn:9092";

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
        String schemaRegistryUrl =
                "http://data31.bigdata.9f.cn:8081,http://data32.bigdata.9f.cn:8081,http://data33.bigdata.9f.cn:8081,http://data34.bigdata.9f.cn:8081,http://data35.bigdata.9f.cn:8081";
        CachedSchemaRegistryClient schemaRegistryClient =
                new CachedSchemaRegistryClient(schemaRegistryUrl, 10);
        String keySchema = fetchSchemaFromRegistry(keySubject, schemaRegistryClient);
        String valueSchema = fetchSchemaFromRegistry(valueSubject, schemaRegistryClient);

        String beijingTime = "2024-03-02T00:00:00.000";
        long startTimestamp = convertBeijingTimeToTimestamp(beijingTime);
        // endTimestamp = startTimestamp + 24小时
        long endTimestamp = startTimestamp + (1000 * 60 * 60 * 24);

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
                        .load();
        //        kafkaDataset.show(20);
        //        kafkaDataset.orderBy(col("timestamp").desc()).show(20);
        //        kafkaDataset.orderBy(col("timestamp").asc()).show(20);

        // 定义窗口规范，partitionBy 按 id 和 category 分组，orderBy 按 timestamp 降序
        WindowSpec windowSpec = Window.partitionBy("key").orderBy(col("timestamp").desc());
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
                        put(
                                "schema.registry.url",
                                "http://data31.bigdata.9f.cn:8081,http://data32.bigdata.9f.cn:8081,http://data33.bigdata.9f.cn:8081,http://data34.bigdata.9f.cn:8081,http://data35.bigdata.9f.cn:8081");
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
        deleteDecoderDataset.show(20);
        log.info("deleteDecoderDataset count:{}", deleteDecoderDataset.count());

        Dataset<Row> upsertDecoderDataset =
                lastRecords
                        .filter(col("value").isNotNull())
                        .map(
                                new DecoderAvroFunction(kafkaTopic, converterConfig,valueSchema),
                                EncoderUtil.buildRowEncoder(valueSchema));
        System.out.println("upsertDecoderDataset count:"+upsertDecoderDataset.count());
        upsertDecoderDataset.show();

        String fullTableName = "iceberg.ods.syc_" + kafkaTopic.replaceAll("\\.", "_");
        String temp_view_name = "upsert_iceberg_temp_view";
        Schema keyKafkaConnectSchema = EncoderUtil.getKafkaConnectSchema(keySchema);
        List<Field> keyFields = keyKafkaConnectSchema.fields();
        List<String> keyFieldNames = new ArrayList<>();
        for (Field keyField : keyFields) {
            keyFieldNames.add(keyField.name());
        }
        StructField[] fields = upsertDecoderDataset.schema().fields();
        List<String> fieldNames = new ArrayList<>();
        for (StructField field : fields) {
            fieldNames.add(field.name());
        }
//        Column[] keyColumns = (Column[]) keyFieldNames.stream().map(Column::new).toArray();
        deleteDecoderDataset = deleteDecoderDataset.unionByName(upsertDecoderDataset.select("accountid","kafka_timestamp"));

        System.out.println("deleteDecoderDataset count:"+deleteDecoderDataset.count());
        deleteDecoderDataset.show();

        deleteDecoderDataset.createOrReplaceTempView("delete_temp_view");
        String deleteSql =
                "DELETE FROM iceberg.ods.syc_db12005_cf_db_user_wk_account AS full_table\n"
                        + "WHERE EXISTS (SELECT delete_temp_view.accountid FROM delete_temp_view WHERE full_table.accountid = delete_temp_view.accountid)";
        sparkSession.sql(deleteSql);


        upsertDecoderDataset.createOrReplaceTempView("upsert_temp_view");
        String insertSql = "INSERT into iceberg.ods.syc_db12005_cf_db_user_wk_account select * from upsert_temp_view";
        sparkSession.sql(insertSql);
//        String mergeSql = buildMergeSql(fullTableName, temp_view_name, keyFieldNames, fieldNames);
//        sparkSession.sql(mergeSql);

        //        deleteDecoderDataset.unionByName()
        //        Dataset<Row> upsertIcebergDataset =
        // deleteDecoderDataset.unionByName(insertIcebergDataset);
        //        upsertIcebergDataset.show(20);
        //        upsertIcebergDataset.createOrReplaceTempView("upsert_iceberg_temp_view");
        //        sparkSession
        //                .sql(
        //                        "CRE  ATE TABLE iceberg.ods.syc_increment_wk_wk_account USING
        // iceberg AS select * from upsert_iceberg_temp_view;")
        //                .show();
        //
        //        sparkSession.sql("select * from iceberg.ods.syc_increment_wk_wk_account limit
        // 20").show(20);
        //        sparkSession.sql("select count(*) from
        // iceberg.ods.syc_increment_wk_wk_account").show();
        //        sparkSession.sql("select count(*) from iceberg.ods.syc_wk_wk_account").show();
        //        sparkSession.sql("select count(*) from iceberg.jfu_ods.wk_wk_account").show();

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

        int size = fieldNames.size();
        for (int i = 0; i < size; i++) {
            String fieldName = fieldNames.get(i);
            if (!keyNames.contains(fieldName)) {
                upsert.append("full_table.")
                        .append(fieldName)
                        .append("=temp_view.")
                        .append(fieldName);
            }
            insert_pre.append(fieldName);
            insert_after.append("temp_view.").append(fieldName);
            if (i < (size - 1)) {
                if (!keyNames.contains(fieldName)) {
                    upsert.append(",");
                }
                insert_pre.append(",");
                insert_after.append(",");
            }
        }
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
