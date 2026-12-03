package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICE;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICEFULL;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICETPS;

public class ChgSelfServiceDeviceFullTransformation extends BaseTransformation {

    public static final String CODE = CHG_SELFSERVICEDEVICEFULL;

    public ChgSelfServiceDeviceFullTransformation(App app) {
        super(app, CODE);
    }

    @Override
    public void run() {
        SparkSession spark = SparkSession.active();
        Dataset<Row> preselect = spark.sql(getPreselectSQL()).distinct();
        PreloadSupport.writeStgTable(STG_SCHEMA, CODE, preselect);
    }

    public static String getPreselectSQL() {
        return "  select      " +
            "      distinct      " +
            "          self_service_device_num,     " +
            "          self_service_device_iinventory_num,     " +
            "          self_service_device_serial_num,     " +
            "          mcc_code,     " +
            "          merchant_num,     " +
            "          cashless_pay_flag,     " +
            "          reg_dttm,     " +
            "          sid     " +
            "  from (     " +
            "      select   distinct   " +
            "          coalesce(t_ssd.self_service_device_num, t_ssd_tps.self_service_device_num) as self_service_device_num, " +
            "          coalesce(t_ssd.self_service_device_iinventory_num, t_ssd_tps.self_service_device_iinventory_num) as self_service_device_iinventory_num, " +
            "          coalesce(t_ssd.self_service_device_serial_num,    t_ssd_tps.self_service_device_serial_num) as self_service_device_serial_num, " +
            "          coalesce(t_ssd.mcc_code, t_ssd_tps.mcc_code) as mcc_code, " +
            "          coalesce(t_ssd.merchant_num, t_ssd_tps.merchant_num) as merchant_num, " +
            "          coalesce(t_ssd.cashless_pay_flag, t_ssd_tps.cashless_pay_flag) as cashless_pay_flag, " +
            "          coalesce(t_ssd.reg_dttm, t_ssd_tps.reg_dttm) as reg_dttm, " +
            "          coalesce(t_ssd.sid, t_ssd_tps.sid) as sid " +
            "      from ( " +
            "          select  distinct " +
            "              self_service_device_num, " +
            "              self_service_device_iinventory_num, " +
            "              self_service_device_serial_num, " +
            "              mcc_code, " +
            "              merchant_num, " +
            "              cashless_pay_flag, " +
            "              reg_dttm, " +
            "              sid " +
            "          from  " +
            "              " + STG_SCHEMA + "." + CHG_SELFSERVICEDEVICE + " as t_ssd " +
            "          where  " +
            "              nullif(trim(self_service_device_num), '') is not null  " +
            "      ) as t_ssd " +
            "      full join (     " +
            "          select    distinct  " +
            "              self_service_device_num,     " +
            "              null as self_service_device_iinventory_num,     " +
            "              null as self_service_device_serial_num,     " +
            "              null as mcc_code,     " +
            "              null as merchant_num,     " +
            "              null as cashless_pay_flag,     " +
            "              null as reg_dttm,     " +
            "              sid " +
            "          from      " +
            "              " + STG_SCHEMA + "." + CHG_SELFSERVICEDEVICETPS + "     " +
            "          where      " +
            "              nullif(trim(sid), '') is not null  " +
            "      ) as t_ssd_tps " +
            "      on t_ssd.sid = t_ssd_tps.sid " +
            "  ) as t ";
    }
}
