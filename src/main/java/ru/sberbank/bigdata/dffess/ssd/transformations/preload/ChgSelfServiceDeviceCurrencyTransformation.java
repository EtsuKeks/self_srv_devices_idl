package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICECURRENCY;

public class ChgSelfServiceDeviceCurrencyTransformation extends BaseTransformation {

    public static final String CODE = CHG_SELFSERVICEDEVICECURRENCY;

    public ChgSelfServiceDeviceCurrencyTransformation(App app) {
        super(app, CODE);
    }

    @Override
    public void run() {
        SparkSession spark = SparkSession.active();
        Dataset<Row> preselect = spark.sql(getPreselectSQL()).distinct();
        PreloadSupport.writeStgTable(STG_SCHEMA, CODE, preselect);
    }

    public static String getPreselectSQL() {
        return " select    " +
            "            crncy_gold.sid as crncy_gold_sid,   " +
            "            crncy_gold.crncy_sk as crncy_gold_sk,   " +
            "            crncy.sid as crncy_sid,   " +
            "            concat_ws('|', crncy.sid, self_service_device.sid) as self_service_device_currency_sid,   " +
            "            self_service_device.sid as self_service_device_sid   " +
            "        from    " +
            "            usl_self_srv_devices_ndl_parus_snp.self_service_device_currency as self_service_device_currency   " +
            "        left join (   " +
            "            select    " +
            "                distinct case when sid like 'RU%' then 'RUB' else sid end as sid,   " +
            "                case when iso_code like 'RU%' then 'RUB' else iso_code end as iso_code,    " +
            "                crncy_dp_code,   " +
            "                crncy_sk   " +
            "            from    " +
            "                usl_self_srv_devices_ndl_parus_snp.crncy as crncy    " +
            "             WHERE NOT COALESCE(crncy.deleted_flag, FALSE)   " +
            "        ) crncy   " +
            "            on    " +
            "                self_service_device_currency.crncy_sk = crncy.crncy_sk   " +
            "        left join (   " +
            "            select    " +
            "                distinct *   " +
            "            from    " +
            "                usl_self_srv_devices_ndl_parus_snp.self_service_device WHERE NOT COALESCE(deleted_flag, FALSE)   " +
            "        ) self_service_device   " +
            "            on   " +
            "                self_service_device_currency.self_service_device_sk = self_service_device.self_service_device_sk   " +
            "        left join (   " +
            "            select    " +
            "                crncy.crncy_sk,   " +
            "                crncy.digital_code,   " +
            "                crncy.iso_code,   " +
            "                crncy.sid   " +
            "            from    " +
            "                usl_rdm_idl_spark_snp.crncy   " +
            "            inner join    " +
            "                usl_rdm_idl_spark_snp.crncy_h   " +
            "                    on    " +
            "                        crncy.crncy_sk = crncy_h.crncy_sk   " +
            "                        and current_date >= crncy_h.start_dt   " +
            "                        and current_date <= crncy_h.end_dt   " +
            "             where    " +
            "                    NOT COALESCE(deleted_flag, FALSE)   " +
            "                        " +
            "        ) crncy_gold   " +
            "            on crncy.iso_code = crncy_gold.iso_code   " +
            "         where current_date() between self_service_device_currency.start_dt and self_service_device_currency.end_dt ";
    }
}
