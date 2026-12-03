package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICETPS;

public class ChgSelfServiceDeviceTpsTransformation extends BaseTransformation {

    public static final String CODE = CHG_SELFSERVICEDEVICETPS;

    public ChgSelfServiceDeviceTpsTransformation(App app) {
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
            "        sid, " +
            "        cast(self_service_device_sk as string) as self_service_device_sk, " +
            "        self_service_device_num, " +
            "        self_service_device_dp_code " +
            "from ( " +
            "    select  " +
            "        sid, " +
            "        self_service_device_sk, " +
            "        self_service_device_num, " +
            "        self_service_device_dp_code " +
            "    from " +
            "        usl_self_srv_devices_ndl_p_tps_snp.self_service_device WHERE NOT COALESCE(deleted_flag, FALSE) " +
            "    union all " +
            "    select " +
            "        sid, " +
            "        self_service_device_sk, " +
            "        self_service_device_num, " +
            "        self_service_device_dp_code " +
            "    from " +
            "        usl_self_srv_devices_ndl_smv_snp.self_service_device WHERE NOT COALESCE(deleted_flag, FALSE) " +
            ") self_service_device ";
    }
}
