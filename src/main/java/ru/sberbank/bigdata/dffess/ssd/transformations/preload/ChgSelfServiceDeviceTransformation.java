package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICE;

public class ChgSelfServiceDeviceTransformation extends BaseTransformation {

    public static final String CODE = CHG_SELFSERVICEDEVICE;

    public ChgSelfServiceDeviceTransformation(App app) {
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
            "    self_service_device_num, " +
            "    self_service_device_iinventory_num, " +
            "    self_service_device_serial_num, " +
            "    mcc_code, " +
            "    merchant_num, " +
            "    cashless_pay_flag, " +
            "    reg_dttm, " +
            "    sid " +
            "from  " +
            "    usl_self_srv_devices_ndl_parus_snp.self_service_device as self_service_device WHERE NOT COALESCE(deleted_flag, FALSE) ";
    }
}
