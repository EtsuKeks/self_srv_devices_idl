package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Arrays;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICEMODEL;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.SELFSERVICEDEVICEMODEL;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class SelfServiceDeviceModelTransformation extends BaseTransformation {

    public static final String CODE = SELFSERVICEDEVICEMODEL;

    public SelfServiceDeviceModelTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.self_service_device_model.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_self_service_device_model — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> model = readTable(STG_SCHEMA, CHG_SELFSERVICEDEVICEMODEL);
        model = model
            .select(
                lit(false).as(DELETED_FLAG),
                lit(false).as(DIRTY_FLAG),
                col("manufacturer_name").as(SELF_SERVICE_DEVICE_MODEL_MANUFACTURER_NAME),
                col("model_name").as(SELF_SERVICE_DEVICE_MODEL_MODEL_NAME),
                col("cashin_flag").as(SELF_SERVICE_DEVICE_MODEL_CASHIN_FLAG),
                col("cashrecycling_flag").as(SELF_SERVICE_DEVICE_MODEL_CASHRECYCLING_FLAG),
                // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
                col("self_service_device_type_sid").as(SELF_SERVICE_DEVICE_MODEL_TYPE_SELF_SERVICE_DEVICE_TYPE_SID),
                col("self_service_device_model_sid").as(SELF_SERVICE_DEVICE_MODEL_SID),
                col("self_service_device_model_sid").as(SELF_SERVICE_DEVICE_MODEL_SELF_SERVICE_DEVICE_MODEL_SID),
                col("cashout_flag").as(SELF_SERVICE_DEVICE_MODEL_CASHOUT_FLAG),
                lit(SHORT_PRODUCT_CODE).as(SELF_SERVICE_DEVICE_MODEL_SELF_SERVICE_DEVICE_MODEL_DP_CODE),
                lit(SHORT_PRODUCT_CODE).as(SELF_SERVICE_DEVICE_MODEL_TYPE_SELF_SERVICE_DEVICE_TYPE_DP_CODE)
            ).distinct();

        Dataset<Row> result = addSk(model, SELFSERVICEDEVICEMODEL,
            Arrays.asList("type@self_service_device_type", "@self_service_device_model"));

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
