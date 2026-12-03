package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Collections;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICESTATUS;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.SELFSERVICEDEVICESTATUS;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class SelfServiceDeviceStatusTransformation extends BaseTransformation {

    public static final String CODE = SELFSERVICEDEVICESTATUS;

    public SelfServiceDeviceStatusTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.self_service_device_status.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_self_service_device_status — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> status = readTable(STG_SCHEMA, CHG_SELFSERVICEDEVICESTATUS);
        status = status
            .select(
                lit(false).as(DELETED_FLAG),
                lit(false).as(DIRTY_FLAG),
                col("self_service_device_status_code").as(SELF_SERVICE_DEVICE_STATUS_SELF_SERVICE_DEVICE_STATUS_CODE),
                col("self_service_device_status_name").as(SELF_SERVICE_DEVICE_STATUS_SELF_SERVICE_DEVICE_STATUS_NAME),
                col("self_service_device_status_desc_txt")
                    .as(SELF_SERVICE_DEVICE_STATUS_SELF_SERVICE_DEVICE_STATUS_DESC_TXT),
                col("sid").as(SELF_SERVICE_DEVICE_STATUS_SID),
                // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
                col("sid").as(SELF_SERVICE_DEVICE_STATUS_SELF_SERVICE_DEVICE_STATUS_SID),
                lit(SHORT_PRODUCT_CODE).as(SELF_SERVICE_DEVICE_STATUS_SELF_SERVICE_DEVICE_STATUS_DP_CODE)
            ).distinct();

        Dataset<Row> result = addSk(status, SELFSERVICEDEVICESTATUS,
            Collections.singletonList("@self_service_device_status"));

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
