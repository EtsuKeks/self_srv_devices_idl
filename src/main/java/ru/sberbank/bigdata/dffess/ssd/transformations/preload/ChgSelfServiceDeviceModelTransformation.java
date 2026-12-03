package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICEMODEL;

public class ChgSelfServiceDeviceModelTransformation extends BaseTransformation {

    public static final String CODE = CHG_SELFSERVICEDEVICEMODEL;

    public ChgSelfServiceDeviceModelTransformation(App app) {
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
            "    self_service_device_model.manufacturer_name, " +
            "    self_service_device_model.model_name, " +
            "    self_service_device_model.cashin_flag, " +
            "    self_service_device_model.cashrecycling_flag, " +
            "    self_service_device_type.sid as self_service_device_type_sid, " +
            "    self_service_device_model.sid as self_service_device_model_sid, " +
            "    self_service_device_model.cashout_flag " +
            "from  " +
            "    usl_self_srv_devices_ndl_parus_snp.self_service_device_model as self_service_device_model " +
            "left join ( " +
            "    select  " +
            "        distinct * " +
            "    from  " +
            "        usl_self_srv_devices_ndl_parus_snp.self_service_device_type WHERE NOT COALESCE(deleted_flag, FALSE) " +
            ") self_service_device_type " +
            "ON  " +
            "    self_service_device_model.type_self_service_device_type_sk = self_service_device_type.self_service_device_type_sk WHERE NOT COALESCE(self_service_device_model.deleted_flag, FALSE) ";
    }
}
