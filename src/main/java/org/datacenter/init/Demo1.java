package org.datacenter.init;

import org.apache.spark.sql.SparkSession;

public class Demo1 {
    public static void main(String[] args) {

        // 初始化SparkSession，注意在.yarn()之后设置Hive支持
        SparkSession sparkSession = SparkSession
                .builder()
                .appName("Spark SQL Example")
                .master("yarn")
                .config("spark.sql.extensions","org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
                .config("spark.sql.catalog.iceberg.type", "hive")
                .config(
                        "spark.sql.catalog.iceberg.uri",
                        "thrift://data26.bigdata.9f.cn:9083,thrift://data27.bigdata.9f.cn:9083,thrift://data28.bigdata.9f.cn:9083,thrift://data29.bigdata.9f.cn:9083,thrift://data30.bigdata.9f.cn:9083")
                .enableHiveSupport()
                .getOrCreate();

        sparkSession.sql("show catalogs;").show();
        sparkSession.sql("show databases;").show();
        sparkSession.sql("use jfu_ods;");
        sparkSession.sql("show tables;").show();
        sparkSession.sql("select count(*) from iceberg.jfu_ods.wk_wk_customer;").show();
        sparkSession.sql("select * from iceberg.jfu_ods.wk_wk_customer limit 10;").show();

        // 停止SparkSession
        sparkSession.stop();
    }
}