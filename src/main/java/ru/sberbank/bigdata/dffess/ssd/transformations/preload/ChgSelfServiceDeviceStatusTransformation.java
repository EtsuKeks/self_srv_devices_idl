package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICESTATUS;

public class ChgSelfServiceDeviceStatusTransformation extends BaseTransformation {

    public static final String CODE = CHG_SELFSERVICEDEVICESTATUS;

    public ChgSelfServiceDeviceStatusTransformation(App app) {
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
            "    self_service_device_status.self_service_device_status_code, " +
            "    self_service_device_status.self_service_device_status_name, " +
            "    self_service_device_status.self_service_device_status_desc_txt, " +
            "    self_service_device_status.sid " +
            "from  " +
            "    usl_self_srv_devices_ndl_parus_snp.self_service_device_status as self_service_device_status WHERE NOT COALESCE(deleted_flag, FALSE) ";
    }
}
