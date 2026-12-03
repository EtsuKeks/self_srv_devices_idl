package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.dffess.ssd.common.LoadDate;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Arrays;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.date_sub;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.when;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.SsdConstant.VSPC_IDL;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICEH;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.SELFSERVICEDEVICEH;
import static ru.sberbank.bigdata.sl.rt.core.Constants.END_DT_FIELD_NAME;
import static ru.sberbank.bigdata.sl.rt.core.Constants.PLUS_INFINITY_DT;
import static ru.sberbank.bigdata.sl.rt.core.Constants.START_DT_FIELD_NAME;

public class SelfServiceDeviceHTransformation extends BaseTransformation {

    public static final String CODE = SELFSERVICEDEVICEH;

    public SelfServiceDeviceHTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.self_service_device.sat=h");
    }

    @Override
    public void run() {
        // Дата загрузки этого шага.
        LoadDate.start();

        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_self_service_device_h — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> ssh = readTable(STG_SCHEMA, CHG_SELFSERVICEDEVICEH);
        ssh = ssh
            .select(
                col("network_addr_val").as(SELF_SERVICE_DEVICE_H_NETWORK_ADDR_VAL),
                col("software_version_txt").as(SELF_SERVICE_DEVICE_H_SOFTWARE_VERSION_TXT),
                col("block_flag").as(SELF_SERVICE_DEVICE_H_BLOCK_FLAG),
                col("barcode_reader_flag").as(SELF_SERVICE_DEVICE_H_BARCODE_READER_FLAG),
                col("audio_out_flag").as(SELF_SERVICE_DEVICE_H_AUDIO_OUT_FLAG),
                col("nfc_flag").as(SELF_SERVICE_DEVICE_H_NFC_FLAG),
                col("owner_name").as(SELF_SERVICE_DEVICE_H_OWNER_NAME),
                // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
                col("self_service_device_status_sid")
                    .as(SELF_SERVICE_DEVICE_H_STATUS_SELF_SERVICE_DEVICE_STATUS_SID),
                col("self_service_device_condition_sid")
                    .as(SELF_SERVICE_DEVICE_H_CONDITION_SELF_SERVICE_DEVICE_CONDITION_SID),
                col("self_service_device_model_sid")
                    .as(SELF_SERVICE_DEVICE_H_MODEL_SELF_SERVICE_DEVICE_MODEL_SID),
                col("self_service_device_place_access_interval_schedule_client_txt")
                    .as(SELF_SERVICE_DEVICE_H_SELF_SERVICE_DEVICE_PLACE_ACCESS_INTERVAL_SCHEDULE_CLIENT_TXT),
                col("self_service_device_place_access_interval_schedule_inkas_txt")
                    .as(SELF_SERVICE_DEVICE_H_SELF_SERVICE_DEVICE_PLACE_ACCESS_INTERVAL_SCHEDULE_INKAS_TXT),
                col("self_service_device_place_access_interval_schedule_flm_txt")
                    .as(SELF_SERVICE_DEVICE_H_SELF_SERVICE_DEVICE_PLACE_ACCESS_INTERVAL_SCHEDULE_FLM_TXT),
                col("self_service_device_place_access_interval_schedule_slm_txt")
                    .as(SELF_SERVICE_DEVICE_H_SELF_SERVICE_DEVICE_PLACE_ACCESS_INTERVAL_SCHEDULE_SLM_TXT),
                col("self_collection_flag").as(SELF_SERVICE_DEVICE_H_SELF_COLLECTION_FLAG),
                col("self_service_device_button_screen_flag")
                    .as(SELF_SERVICE_DEVICE_H_SELF_SERVICE_DEVICE_BUTTON_SCREEN_FLAG),
                col("cash_accept_module_active_flag").as(SELF_SERVICE_DEVICE_H_CASH_ACCEPT_MODULE_ACTIVE_FLAG),
                col("self_service_device_portable_flag")
                    .as(SELF_SERVICE_DEVICE_H_SELF_SERVICE_DEVICE_PORTABLE_FLAG),
                col("self_service_device_touch_screen_flag")
                    .as(SELF_SERVICE_DEVICE_H_SELF_SERVICE_DEVICE_TOUCH_SCREEN_FLAG),
                when(col("vspc_owner_sid").isNotNull(), col("vspc_owner_sid"))
                    .otherwise(col("div_owner_sid")).as(SELF_SERVICE_DEVICE_H_DIV_OWNER_ID_DIV_SID),
                when(col("vspc_place_sid").isNotNull(), col("vspc_place_sid"))
                    .otherwise(col("div_place_sid")).as(SELF_SERVICE_DEVICE_H_DIV_PLACE_ID_DIV_SID),
                col("self_service_device_sid").as(SELF_SERVICE_DEVICE_H_SELF_SERVICE_DEVICE_SID),
                col("addr_place_sid").as(SELF_SERVICE_DEVICE_H_SELF_SERVICE_DEVICE_ADDR_PLACE_SID),
                lit(SHORT_PRODUCT_CODE).as(SELF_SERVICE_DEVICE_H_CONDITION_SELF_SERVICE_DEVICE_CONDITION_DP_CODE),
                when(col("vspc_owner_sid").isNotNull(), lit(VSPC_IDL))
                    .otherwise(lit(SHORT_PRODUCT_CODE)).as(SELF_SERVICE_DEVICE_H_DIV_OWNER_ID_DIV_DP_CODE),
                when(col("vspc_place_sid").isNotNull(), lit(VSPC_IDL))
                    .otherwise(lit(SHORT_PRODUCT_CODE)).as(SELF_SERVICE_DEVICE_H_DIV_PLACE_ID_DIV_DP_CODE),
                lit(SHORT_PRODUCT_CODE).as(SELF_SERVICE_DEVICE_H_MODEL_SELF_SERVICE_DEVICE_MODEL_DP_CODE),
                lit(SHORT_PRODUCT_CODE).as(SELF_SERVICE_DEVICE_H_SELF_SERVICE_DEVICE_ADDR_PLACE_DP_CODE),
                lit(SHORT_PRODUCT_CODE).as(SELF_SERVICE_DEVICE_H_SELF_SERVICE_DEVICE_DP_CODE),
                lit(SHORT_PRODUCT_CODE).as(SELF_SERVICE_DEVICE_H_STATUS_SELF_SERVICE_DEVICE_STATUS_DP_CODE),
                // Технические колонки (ctl_loading, ctl_validfrom и др.) — не наши: RT-FW выбрасывает их из входа и ставит сам.
                // Даты версии end_dt и start_dt — наши: публикатор требует их во входе.
                col(START_DT_FIELD_NAME).as(START_DT_FIELD_NAME),
                col(END_DT_FIELD_NAME).as(END_DT_FIELD_NAME)
            ).distinct();

        // Даты версии заполняем так же, как загрузчик ESSA-версии витрины: INIT — история как пришла из chg_self_service_device_h,
        // INCR — start_dt = день загрузки − 1, end_dt = 9999-12-31.
        if (getApp().ctx().getLoadMode() == App.LoadMode.INCREMENT) {
            ssh = ssh.withColumn(START_DT_FIELD_NAME, date_sub(lit(LoadDate.sqlDate()), 1))
                     .withColumn(END_DT_FIELD_NAME, lit(PLUS_INFINITY_DT).cast("date"));
        }

        Dataset<Row> result = addSk(ssh, SELFSERVICEDEVICEH, Arrays.asList(
            "status@self_service_device_status",
            "condition@self_service_device_condition",
            "model@self_service_device_model",
            "div_owner_id@div",
            "div_place_id@div",
            "@self_service_device",
            "self_service_device@addr_place"
        ));
        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом
        // и сразу выйдет на пустом инкременте. Поэтому сначала приводим и проверяем типы и корректно обрабатываем пустой INCR в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
