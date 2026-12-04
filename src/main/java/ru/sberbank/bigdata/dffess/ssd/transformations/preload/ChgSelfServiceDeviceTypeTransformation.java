package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICETYPE;

public class ChgSelfServiceDeviceTypeTransformation extends BaseTransformation {

    public static final String CODE = CHG_SELFSERVICEDEVICETYPE;

    public ChgSelfServiceDeviceTypeTransformation(App app) {
        super(app, CODE);
    }

    @Override
    public void run() {
        SparkSession spark = SparkSession.active();
        Dataset<Row> preselect = spark.sql(getPreselectSQL()).distinct();
        PreloadSupport.writeStgTable(STG_SCHEMA, CODE, preselect);
    }

    public static String getPreselectSQL() {
        return "SELECT " +
            "ebx_rep_m_slfsrvdvctype_0001_self_service_device_type.code AS self_service_device_type_code, " +
            "ebx_rep_m_slfsrvdvctype_0001_self_service_device_type.name00 AS self_service_device_type_name, " +
            "ebx_rep_m_slfsrvdvctype_0001_self_service_device_type.code AS sid " +
            "FROM " +
            "usl_self_srv_devices_idl_in_snp.ebx_rep_m_slfsrvdvctype_0001_self_service_device_type AS ebx_rep_m_slfsrvdvctype_0001_self_service_device_type " +
            "UNION " +
            "SELECT " +
            "self_service_device_type.self_service_device_type_code AS self_service_device_type_code, " +
            "self_service_device_type.self_service_device_type_name AS self_service_device_type_name, " +
            "self_service_device_type.sid " +
            "FROM " +
            "usl_self_srv_devices_ndl_parus_snp.self_service_device_type AS self_service_device_type " +
            "WHERE NOT COALESCE(deleted_flag, FALSE)";
    }
}
