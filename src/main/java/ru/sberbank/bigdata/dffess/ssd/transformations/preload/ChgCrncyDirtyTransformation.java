package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_CRNCY_DIRTY;

public class ChgCrncyDirtyTransformation extends BaseTransformation {

    public static final String CODE = CHG_CRNCY_DIRTY;

    public ChgCrncyDirtyTransformation(App app) {
        super(app, CODE);
    }

    @Override
    public void run() {
        SparkSession spark = SparkSession.active();
        Dataset<Row> preselect = spark.sql(getPreselectSQL()).distinct();
        PreloadSupport.writeStgTable(STG_SCHEMA, CODE, preselect);
    }

    public static String getPreselectSQL() {
        return " SELECT  distinct " +
            "        crncy.digital_code as crncy_digital_code, " +
            "        crncy.sid as crncy_sid " +
            " FROM " +
            " ( " +
            "     SELECT  crncy_dp_code " +
            "            ,crncy_sk " +
            "            ,cast(cast(digital_code AS bigint) AS string) AS digital_code " +
            "            ,cast(cast(sid AS bigint) AS string)          AS sid " +
            "     FROM usl_self_srv_devices_ndl_p_tps_snp.crncy " +
            "     WHERE NOT COALESCE(deleted_flag, FALSE)  " +
            "     UNION ALL " +
            "     SELECT  crncy_dp_code " +
            "            ,crncy_sk " +
            "            ,cast(cast(digital_code AS bigint) AS string) AS digital_code " +
            "            ,cast(cast(sid AS bigint) AS string)          AS sid " +
            "     FROM usl_self_srv_devices_ndl_smv_snp.crncy " +
            "     WHERE NOT COALESCE(deleted_flag, FALSE)  " +
            "     UNION ALL " +
            "     SELECT  crncy_dp_code " +
            "            ,crncy_sk " +
            "            ,case when iso_code like 'RU%' then 'RUB' else iso_code end as digital_code " +
            "            ,case when sid like 'RU%' then 'RUB' else sid end as sid " +
            "     FROM usl_self_srv_devices_ndl_parus_snp.crncy " +
            "     WHERE NOT COALESCE(deleted_flag, FALSE)  " +
            " ) crncy " +
            " left join ( " +
            "     SELECT  crncy.crncy_sk " +
            "         ,crncy.sid " +
            "         ,crncy.digital_code " +
            "         ,crncy.iso_code " +
            "     FROM usl_rdm_idl_spark_snp.crncy " +
            "     INNER JOIN usl_rdm_idl_spark_snp.crncy_h " +
            "         ON crncy.crncy_sk = crncy_h.crncy_sk  " +
            "         AND current_date() between crncy_h.start_dt and crncy_h.end_dt " +
            "     WHERE NOT COALESCE(deleted_flag, FALSE) " +
            " ) as crncy_gold " +
            " on cast(crncy.digital_code as bigint) = cast(crncy_gold.digital_code as bigint) " +
            " or crncy.digital_code = crncy_gold.iso_code " +
            " WHERE crncy.sid is not null and crncy_gold.sid is null ";
    }
}
