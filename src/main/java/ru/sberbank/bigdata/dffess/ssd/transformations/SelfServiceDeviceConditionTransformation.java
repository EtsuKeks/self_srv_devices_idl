package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Collections;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICECONDITION;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.SELFSERVICEDEVICECONDITION;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class SelfServiceDeviceConditionTransformation extends BaseTransformation {

    public static final String CODE = SELFSERVICEDEVICECONDITION;

    public SelfServiceDeviceConditionTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.self_service_device_condition.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_self_service_device_condition — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> condition = readTable(STG_SCHEMA, CHG_SELFSERVICEDEVICECONDITION);
        condition = condition
            .select(
                lit(false).as(DELETED_FLAG),
                lit(false).as(DIRTY_FLAG),
                col("self_service_device_condition_code").as(SELF_SERVICE_DEVICE_CONDITION_SELF),
                col("self_service_device_condition_name")
                    .as(SELF_SERVICE_DEVICE_CONDITION_SELF_SERVICE_DEVICE_CONDITION_NAME),
                col("self_service_device_condition_desc_txt")
                    .as(SELF_SERVICE_DEVICE_CONDITION_SELF_SERVICE_DEVICE_CONDITION_DESC_TXT),
                col("sid").as(SELF_SERVICE_DEVICE_CONDITION_SID),
                // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
                col("sid").as(SELF_SERVICE_DEVICE_CONDITION_SELF_SERVICE_DEVICE_CONDITION_SID),
                lit(SHORT_PRODUCT_CODE).as(SELF_SERVICE_DEVICE_CONDITION_SELF_SERVICE_DEVICE_CONDITION_DP_CODE)
            ).distinct();

        Dataset<Row> result = addSk(condition, SELFSERVICEDEVICECONDITION,
            Collections.singletonList("@self_service_device_condition"));

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
