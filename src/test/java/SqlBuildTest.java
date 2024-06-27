import java.util.ArrayList;
import java.util.List;

public class SqlBuildTest {

    public static void main(String[] args) {

        List<String> fieldNames = new ArrayList<>();
        fieldNames.add("accountId");
        fieldNames.add("id2");
        fieldNames.add("id3");
        fieldNames.add("id4");
        fieldNames.add("id5");
        List<String> keyNames = new ArrayList<>();
        keyNames.add("accountId");
        String mergeSql =
                buildMergeSql(
                        "iceberg.ods.syc_wk_wk_account",
                        "upsert_iceberg_temp_view",
                        keyNames,
                        fieldNames);
        System.out.println(mergeSql);
    }

    private static String buildMergeSql(
            String full_table, String temp_view, List<String> keyNames, List<String> fieldNames) {

        StringBuilder upsert = new StringBuilder("UPDATE SET ");
        StringBuilder insert_pre = new StringBuilder("INSERT (");
        StringBuilder insert_after = new StringBuilder();

        int size = fieldNames.size();
        for (int i = 0; i < size; i++) {
            String fieldName = fieldNames.get(i);
            upsert.append("full_table.").append(fieldName).append("=temp_view.").append(fieldName);
            insert_pre.append(fieldName);
            insert_after.append("temp_view.").append(fieldName);
            if (i < (size - 1)) {
                upsert.append(",");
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
}
