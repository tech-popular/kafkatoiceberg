package org.datacenter;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Map;

public class ArgsModel {

    /** kafka 地址 */
    private String kafkaBootstrapServers;

    /** kafka topic schema 注册中心的地址 */
    private String kafkaSchemaRegistryUrl;

    /** 数据源topic名称 */
    private String srcKafkaTopic;

    /** 消费截止的消息时间 */
    private String kafkaMessageEndTimestamp;

    /** 开始时间 = 结束时间 - timeInterval */
    private int timeInterval;

    /** 目标数据库名称 */
    private String targetDatabase;

    /** 目标表名 */
    private String targetTableName;

    /** 需要添加的字段以及字段的值 */
    private Map<String, Object> targetTableFields;

    /** 当前快照需要打的tags */
    private Map<String, Integer> tags;

    @JsonCreator
    public ArgsModel(
            @JsonProperty("kafka.bootstrap.servers") String kafkaBootstrapServers,
            @JsonProperty("kafka.schema.registry.urls") String kafkaSchemaRegistryUrl,
            @JsonProperty("kafka.topic") String srcKafkaTopic,
            @JsonProperty("kafka.time.end") String kafkaMessageEndTimestamp,
            @JsonProperty("kafka.time.interval.hours") int timeInterval,
            @JsonProperty("target.database") String targetDatabase,
            @JsonProperty("target.table.name") String targetTableName,
            @JsonProperty("target.table.fields") Map<String, Object> targetTableFields,
            @JsonProperty("target.table.tags") Map<String, Integer> tags) {

        this.kafkaBootstrapServers = kafkaBootstrapServers;
        this.kafkaSchemaRegistryUrl = kafkaSchemaRegistryUrl;
        this.srcKafkaTopic = srcKafkaTopic;
        this.kafkaMessageEndTimestamp = kafkaMessageEndTimestamp;
        this.timeInterval = timeInterval;
        this.targetDatabase = targetDatabase;
        this.targetTableName = targetTableName;
        this.targetTableFields = targetTableFields;
        this.tags = tags;
    }

    @JsonCreator
    @JsonGetter("kafka.bootstrap.servers")
    public String getKafkaBootstrapServers() {
        return kafkaBootstrapServers;
    }

    public void setKafkaBootstrapServers(String kafkaBootstrapServers) {
        this.kafkaBootstrapServers = kafkaBootstrapServers;
    }

    @JsonGetter("kafka.schema.registry.urls")
    public String getKafkaSchemaRegistryUrl() {
        return kafkaSchemaRegistryUrl;
    }

    public void setKafkaSchemaRegistryUrl(String kafkaSchemaRegistryUrl) {
        this.kafkaSchemaRegistryUrl = kafkaSchemaRegistryUrl;
    }

    @JsonGetter("kafka.topic")
    public String getSrcKafkaTopic() {
        return srcKafkaTopic;
    }

    public void setSrcKafkaTopic(String srcKafkaTopic) {
        this.srcKafkaTopic = srcKafkaTopic;
    }

    @JsonGetter("kafka.time.end")
    public String getKafkaMessageEndTimestamp() {
        return kafkaMessageEndTimestamp;
    }

    public void setKafkaMessageEndTimestamp(String kafkaMessageEndTimestamp) {
        this.kafkaMessageEndTimestamp = kafkaMessageEndTimestamp;
    }

    @JsonGetter("kafka.time.interval")
    public int getTimeInterval() {
        return timeInterval;
    }

    public void setTimeInterval(int timeInterval) {
        this.timeInterval = timeInterval;
    }

    @JsonGetter("target.database")
    public String getTargetDatabase() {
        return targetDatabase;
    }

    public void setTargetDatabase(String targetDatabase) {
        this.targetDatabase = targetDatabase;
    }

    @JsonGetter("target.table.name")
    public String getTargetTableName() {
        return targetTableName;
    }

    public void setTargetTableName(String targetTableName) {
        this.targetTableName = targetTableName;
    }

    public Map<String, Object> getTargetTableFields() {
        return targetTableFields;
    }

    public void setTargetTableFields(Map<String, Object> targetTableFields) {
        this.targetTableFields = targetTableFields;
    }

    @JsonGetter("target.table.tags")
    public Map<String, Integer> getTags() {
        return tags;
    }

    public void setTags(Map<String, Integer> tags) {
        this.tags = tags;
    }
}
