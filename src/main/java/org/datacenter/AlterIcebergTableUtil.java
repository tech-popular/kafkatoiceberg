package org.datacenter;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class AlterIcebergTableUtil {

    public static void checkAndAlterIcebergTable(
            SparkSession sparkSession, String tableName, String temp_view_name) {

        List<Row> rows = sparkSession.sql("DESCRIBE TABLE " + tableName).collectAsList();
        Map<String, String> oldCols = new HashMap<>(rows.size());
        for (Row row : rows) {
            oldCols.put(row.getString(0), row.getString(1));
        }

        rows = sparkSession.sql("DESCRIBE TABLE " + temp_view_name).collectAsList();
        Map<String, String> newCols = new HashMap<>(rows.size());
        for (Row row : rows) {
            newCols.put(row.getString(0), row.getString(1));
        }

        // 把新列集合中已经存在历史列集合的列删除，剩下的就是需要alter add的
        newCols.remove("op");
        for (String colName : oldCols.keySet()) {
            newCols.remove(colName);
        }

        if (newCols.size() > 0) {
            StringBuilder alterStr = new StringBuilder();
            ArrayList<String> colNames = new ArrayList<>(newCols.keySet());
            int size = colNames.size();
            for (int i = 0; i < size; i++) {
                String colName = colNames.get(i);
                alterStr.append(colName).append(" ").append(newCols.get(colName));
                if (i < size - 1) {
                    alterStr.append(",");
                }
            }
            String sqlText = " ALTER TABLE " + tableName + " ADD COLUMNS ( " + alterStr + " )";
            sparkSession.sql(sqlText);
        }
        //        ALTER TABLE table_identifier ADD COLUMNS ( col_spec [ , ... ] )
    }
}
