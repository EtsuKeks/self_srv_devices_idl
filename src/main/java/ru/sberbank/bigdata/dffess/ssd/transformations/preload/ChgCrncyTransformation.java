package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_CRNCY;

public class ChgCrncyTransformation extends BaseTransformation {

    public static final String CODE = CHG_CRNCY;

    public ChgCrncyTransformation(App app) {
        super(app, CODE);
    }

    @Override
    public void run() {
        SparkSession spark = SparkSession.active();
        Dataset<Row> preselect = spark.sql(getPreselectSQL()).distinct();
        PreloadSupport.writeStgTable(STG_SCHEMA, CODE, preselect);
    }

    public static String getPreselectSQL() {
        return "select  " +
            "    distinct  " +
            "        crncy_dp_code, " +
            "        crncy_sk, " +
            "        digital_code, " +
            "        sid " +
            "from ( " +
            "    select  " +
            "        crncy_dp_code, " +
            "        crncy_sk, " +
            "        cast(cast(digital_code as bigint) as string) as digital_code, " +
            "        cast(cast(sid as bigint) as string) as sid " +
            "    from " +
            "        usl_self_srv_devices_ndl_p_tps_snp.crncy WHERE NOT COALESCE(deleted_flag, FALSE) " +
            "    union all " +
            "    select " +
            "        crncy_dp_code, " +
            "        crncy_sk, " +
            "        cast(cast(digital_code as bigint) as string) as digital_code, " +
            "        cast(cast(sid as bigint) as string) as sid " +
            "    from " +
            "        usl_self_srv_devices_ndl_smv_snp.crncy WHERE NOT COALESCE(deleted_flag, FALSE) " +
            "    union all " +
            "    select " +
            "        crncy_dp_code, " +
            "        crncy_sk, " +
            "        case when iso_code like 'RU%' then 'RUB' else iso_code end as digital_code, " +
            "        case when sid like 'RU%' then 'RUB' else sid end as sid " +
            "    from " +
            "        usl_self_srv_devices_ndl_parus_snp.crncy WHERE NOT COALESCE(deleted_flag, FALSE) " +
            ") crncy where sid is not null ";
    }
}
