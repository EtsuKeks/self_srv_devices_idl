package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.dffess.ssd.common.LoadDate;
import ru.sberbank.bigdata.dffess.ssd.constant.SsdConstant;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Arrays;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.when;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.SsdConstant.RDM_IDL_SPARK;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_TPS;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.TRANS;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class TransTransformation extends BaseTransformation {

    public static final String CODE = TRANS;

    public TransTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.trans.hub");
    }

    @Override
    protected Integer cutDays() {
        return SsdConstant.parseIncrementDepthDays(app);
    }

    @Override
    public void run() {
        // Дата загрузки этого шага.
        LoadDate.start();
        try {
            // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_tps — наша промежуточная таблица в stg,
            // в meta её нет, поэтому читаем её напрямую.
            Dataset<Row> trans = readTable(STG_SCHEMA, CHG_TPS);
            trans = trans
                .select(
                    lit(false).as(DELETED_FLAG),
                    lit(false).as(DIRTY_FLAG),
                    // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
                    col("self_service_device_sid").as(TRANS_SELF_SERVICE_DEVICE_NUM_SELF_SERVICE_DEVICE_SID),
                    col("trans_bank_card_num").as(TRANS_TRANS_BANK_CARD_NUM),
                    col("trans_acqrng_network_issuer_instit_num").as(TRANS_TRANS_ACQRNG_NETWORK_ISSUER_INSTIT_NUM),
                    col("trans_acqrng_country_digital_code").as(TRANS_TRANS_ACQRNG_COUNTRY_DIGITAL_CODE),
                    col("trans_acqrng_cardholder_latin_name").as(TRANS_TRANS_ACQRNG_CARDHOLDER_LATIN_NAME),
                    col("trans_acqrng_bank_card_valid_num").as(TRANS_TRANS_ACQRNG_BANK_CARD_VALID_NUM),
                    col("trans_acqrng_authoriz_status_num").as(TRANS_TRANS_ACQRNG_AUTHORIZ_STATUS_NUM),
                    col("trans_acqrng_authoriz_typ_num").as(TRANS_TRANS_ACQRNG_AUTHORIZ_TYP_NUM),
                    col("trans_acqrng_instit_equil_num").as(TRANS_TRANS_ACQRNG_INSTIT_EQUIL_NUM),
                    col("trans_acqrng_sbercard_flag").as(TRANS_TRANS_ACQRNG_SBERCARD_FLAG),
                    col("trans_acqrng_rf_flag").as(TRANS_TRANS_ACQRNG_RF_FLAG),
                    col("trans_authoriz_dttm").as(TRANS_TRANS_AUTHORIZ_DTTM),
                    col("trans_authoriz_with_round_amt").as(TRANS_TRANS_AUTHORIZ_WITH_ROUND_AMT),
                    when(col("crncy_gold_sid").isNotNull(), col("crncy_gold_sid"))
                        .otherwise(col("crncy_sid")).as(TRANS_TRANS_CRNCY_SID),
                    col("trans_rrn_num").as(TRANS_TRANS_RRN_NUM),
                    col("trans_contr_name").as(TRANS_TRANS_CONTR_NAME),
                    col("trans_city_name").as(TRANS_TRANS_CITY_NAME),
                    col("trans_intern_resp_num").as(TRANS_TRANS_INTERN_RESP_NUM),
                    col("trans_cancel_flag").as(TRANS_TRANS_CANCEL_FLAG),
                    col("trans_pay_sys_code").as(TRANS_TRANS_PAY_SYS_CODE),
                    col("trans_sid").as(TRANS_TRANS_SID),
                    lit(SHORT_PRODUCT_CODE).as(TRANS_SELF_SERVICE_DEVICE_NUM_SELF_SERVICE_DEVICE_DP_CODE),
                    lit(SHORT_PRODUCT_CODE).as(TRANS_TRANS_DP_CODE),
                    when(col("crncy_gold_sid").isNotNull(), lit(RDM_IDL_SPARK))
                        .otherwise(lit(SHORT_PRODUCT_CODE)).as(TRANS_TRANS_CRNCY_DP_CODE),
                    lit("acqrng > atm").as(TRANS_TYPE_CODE)
                ).distinct();

            // У trans нет собственного trans_sk — в ССК отдаём только внешние ключи (FK).
            Dataset<Row> result = addSk(trans, TRANS,
                Arrays.asList("self_service_device_num@self_service_device", "trans@crncy"));

            // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
            // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
            // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
            publishChecked(result);
        } finally {
            LoadDate.clear();
        }
    }
}
