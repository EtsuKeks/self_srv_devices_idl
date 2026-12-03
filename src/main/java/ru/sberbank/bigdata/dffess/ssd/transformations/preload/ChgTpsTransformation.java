package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.dffess.ssd.common.LoadDate;
import ru.sberbank.bigdata.dffess.ssd.constant.SsdConstant;
import ru.sberbank.bigdata.sl.rt.core.App;
import ru.sberbank.bigdata.sl.rt.logger.core.LogMessage;
import ru.sberbank.bigdata.sl.rt.logger.core.LogType;

import static java.util.Objects.requireNonNull;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_CRNCY;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICETPS;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_TPS;

public class ChgTpsTransformation extends BaseTransformation {

    public static final String CODE = CHG_TPS;

    public ChgTpsTransformation(App app) {
        super(app, CODE);
    }

    @Override
    public void run() {
        LoadDate.start();
        try {
            App.LoadMode loadMode = app.ctx().getLoadMode();
            int maxIncrementDepthDays = SsdConstant.parseIncrementDepthDays(app);
            String startingBusinessDate = SsdConstant.parseStartingBusinessDate(app);

            app.log(new LogMessage("", LogType.TECH_INFO,
                "Starting preselect for " + CODE + ": loadMode=" + loadMode
                + ", maxIncrementDepthDays=" + maxIncrementDepthDays
                + ", startingBusinessDate=" + startingBusinessDate));

            SparkSession spark = SparkSession.active();
            Dataset<Row> preselect = spark.sql(
                getPreselectSQL(loadMode, maxIncrementDepthDays, startingBusinessDate)).distinct();
            PreloadSupport.writeStgTable(STG_SCHEMA, CODE, preselect);
        } finally {
            LoadDate.clear();
        }
    }

    public static String getPreselectSQL(App.LoadMode loadMode, int maxIncrementDepthDays,
                                         String startingBusinessDate) {
        String conditionByDate = getConditionByDate(loadMode, maxIncrementDepthDays, startingBusinessDate);

        return "select distinct " +
            "    self_service_device.self_service_device_num as self_service_device_num, " +
            "    self_service_device.sid as self_service_device_sid, " +
            "    trans.trans_bank_card_num as trans_bank_card_num, " +
            "    trans.trans_acqrng_network_issuer_instit_num as trans_acqrng_network_issuer_instit_num, " +
            "    trans.trans_acqrng_country_digital_code as trans_acqrng_country_digital_code, " +
            "    trans.trans_acqrng_cardholder_latin_name as trans_acqrng_cardholder_latin_name, " +
            "    trans.trans_acqrng_bank_card_valid_num as trans_acqrng_bank_card_valid_num, " +
            "    trans.trans_acqrng_authoriz_status_num as trans_acqrng_authoriz_status_num, " +
            "    trans.trans_acqrng_authoriz_typ_num as trans_acqrng_authoriz_typ_num, " +
            "    trans.trans_acqrng_instit_equil_num as trans_acqrng_instit_equil_num, " +
            "    trans.trans_acqrng_sbercard_flag as trans_acqrng_sbercard_flag, " +
            "    trans.trans_acqrng_rf_flag as trans_acqrng_rf_flag, " +
            "    trans.trans_authoriz_dttm as trans_authoriz_dttm, " +
            "    trans.trans_authoriz_with_round_amt as trans_authoriz_with_round_amt, " +
            "    trans.trans_rrn_num as trans_rrn_num, " +
            "    trans.trans_contr_name as trans_contr_name, " +
            "    trans.trans_city_name as trans_city_name, " +
            "    trans.trans_intern_resp_num as trans_intern_resp_num, " +
            "    trans.trans_cancel_flag as trans_cancel_flag, " +
            "    trans.trans_pay_sys_code as trans_pay_sys_code, " +
            "    trans.trans_sid as trans_sid, " +
            "    trans.self_service_device_num_self_service_device_dp_code as trans_self_service_device_num_self_service_device_dp_code, " +
            "    trans.trans_dp_code as trans_dp_code, " +
            "    trans.trans_crncy_dp_code as trans_crncy_dp_code, " +
            "    trans.type_code as type_code, " +
            "    crncy.digital_code as crncy_digital_code, " +
            "    crncy.sid as crncy_sid, " +
            "    crncy_gold.crncy_sk as crncy_gold_crncy_sk, " +
            "    crncy_gold.sid as crncy_gold_sid " +
            "from ( " +
            "    select distinct " +
            "        self_service_device_num_self_service_device_sk, " +
            "        trans_bank_card_num, " +
            "        trans_acqrng_network_issuer_instit_num, " +
            "        trans_acqrng_country_digital_code, " +
            "        trans_acqrng_cardholder_latin_name, " +
            "        trans_acqrng_bank_card_valid_num, " +
            "        trans_acqrng_authoriz_status_num, " +
            "        trans_acqrng_authoriz_typ_num, " +
            "        trans_acqrng_instit_equil_num, " +
            "        trans_acqrng_sbercard_flag, " +
            "        trans_acqrng_rf_flag, " +
            "        trans_authoriz_dttm, " +
            "        trans_authoriz_with_round_amt, " +
            "        trans_crncy_sk, " +
            "        trans_rrn_num, " +
            "        trans_contr_name, " +
            "        trans_city_name, " +
            "        trans_intern_resp_num, " +
            "        trans_cancel_flag, " +
            "        trans_pay_sys_code, " +
            "        trans_sid, " +
            "        self_service_device_num_self_service_device_dp_code, " +
            "        trans_dp_code, " +
            "        trans_crncy_dp_code, " +
            "        type_code " +
            "    from ( " +
            "        select " +
            "            self_service_device_num_self_service_device_sk, " +
            "            trans_bank_card_num, " +
            "            trans_acqrng_network_issuer_instit_num, " +
            "            t2.digital_code as trans_acqrng_country_digital_code, " +
            "            trans_acqrng_cardholder_latin_name, " +
            "            trans_acqrng_bank_card_valid_num, " +
            "            trans_acqrng_authoriz_status_num, " +
            "            trans_acqrng_authoriz_typ_num, " +
            "            trans_acqrng_instit_equil_num, " +
            "            trans_acqrng_sbercard_flag, " +
            "            trans_acqrng_rf_flag, " +
            "            trans_authoriz_dttm, " +
            "            trans_authoriz_with_round_amt, " +
            "            trans_crncy_sk, " +
            "            trans_rrn_num, " +
            "            trans_contr_name, " +
            "            trans_city_name, " +
            "            trans_intern_resp_num, " +
            "            trans_cancel_flag, " +
            "            trans_pay_sys_code, " +
            "            trans_sid, " +
            "            self_service_device_num_self_service_device_dp_code, " +
            "            trans_dp_code, " +
            "            trans_crncy_dp_code, " +
            "            type_code " +
            "        from  " +
            "            usl_self_srv_devices_ndl_p_tps_snp.trans as t1 " +
            "               left join usl_self_srv_devices_ndl_p_tps_snp.cntry as t2 on t1.trans_acqrng_cntry_sk = t2.cntry_sk and coalesce(t2.deleted_flag, FALSE) IS FALSE " +
            "            where 1=1 " +
            conditionByDate +
            "        union all " +
            "        select  " +
            "            self_service_device_num_self_service_device_sk, " +
            "            trans_bank_card_num, " +
            "            trans_acqrng_network_issuer_instit_num, " +
            "            trans_acqrng_country_digital_code, " +
            "            trans_acqrng_cardholder_latin_name, " +
            "            trans_acqrng_bank_card_valid_num, " +
            "            trans_acqrng_authoriz_status_num, " +
            "            trans_acqrng_authoriz_typ_num, " +
            "            trans_acqrng_instit_equil_num, " +
            "            trans_acqrng_sbercard_flag, " +
            "            trans_acqrng_rf_flag, " +
            "            trans_authoriz_dttm, " +
            "            trans_authoriz_with_round_amt, " +
            "            trans_crncy_sk, " +
            "            trans_rrn_num, " +
            "            trans_contr_name, " +
            "            trans_city_name, " +
            "            trans_intern_resp_num, " +
            "            trans_cancel_flag, " +
            "            trans_pay_sys_code, " +
            "            trans_sid, " +
            "            self_service_device_num_self_service_device_dp_code, " +
            "            trans_dp_code, " +
            "            trans_crncy_dp_code, " +
            "            type_code " +
            "        from " +
            "            usl_self_srv_devices_ndl_smv_snp.trans as t3 where 1=1 " +
            conditionByDate +
            "    ) trans where 1 = 1 " +
            ") as trans " +
            "left join  " +
            "    " + STG_SCHEMA + "." + CHG_CRNCY + " as crncy " +
            "        on trans.trans_crncy_sk = crncy.crncy_sk " +
            "left join " +
            "    " + STG_SCHEMA + "." + CHG_SELFSERVICEDEVICETPS + " as self_service_device " +
            "        on trans.self_service_device_num_self_service_device_sk = self_service_device.self_service_device_sk " +
            "left join ( " +
            "    select  " +
            "        crncy.crncy_sk, " +
            "        crncy.sid, " +
            "        crncy.digital_code, " +
            "        crncy.iso_code " +
            "    from  " +
            "        usl_rdm_idl_spark_snp.crncy " +
            "    inner join  " +
            "        usl_rdm_idl_spark_snp.crncy_h " +
            "            on crncy.crncy_sk = crncy_h.crncy_sk " +
            "            and current_date >= crncy_h.start_dt " +
            "            and current_date <= crncy_h.end_dt " +
            "     where  " +
            "        NOT COALESCE(deleted_flag, FALSE)  " +
            "          " +
            ") crncy_gold " +
            "    on cast(crncy.sid as int) = cast(crncy_gold.digital_code as int) " +
            "    or crncy.sid = crncy_gold.iso_code ";
    }

    private static String getConditionByDate(App.LoadMode loadMode, int maxIncrementDepthDays,
                                             String startingBusinessDate) {
        String stringMaxIncrementDepthDays = String.valueOf(maxIncrementDepthDays);
        if (requireNonNull(loadMode) == App.LoadMode.INITIAL) {
            return " AND p1month > date_format( '" + startingBusinessDate + "', 'yyyyMM') " +
                " AND Cast(trans_authoriz_dttm as date) > trunc( '" + startingBusinessDate + "' , 'MM') ";
        }
        return " " +
            " AND p1month BETWEEN " +
            "       date_format((current_date() - INTERVAL '" + stringMaxIncrementDepthDays + "' DAY), 'yyyyMM') " +
            "       AND date_format(current_date(), 'yyyyMM') " +
            " AND Cast(trans_authoriz_dttm as date) BETWEEN " +
            "       (current_date() - INTERVAL '" + stringMaxIncrementDepthDays + "' DAY) " +
            "       AND current_date() ";
    }
}
