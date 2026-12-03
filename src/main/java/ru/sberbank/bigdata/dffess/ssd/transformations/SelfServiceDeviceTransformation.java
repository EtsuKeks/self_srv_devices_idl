package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Collections;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICEFULL;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.SELFSERVICEDEVICE;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class SelfServiceDeviceTransformation extends BaseTransformation {

    public static final String CODE = SELFSERVICEDEVICE;

    public SelfServiceDeviceTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.self_service_device.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_self_service_device_full — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> ssd = readTable(STG_SCHEMA, CHG_SELFSERVICEDEVICEFULL);
        ssd = ssd
            .select(
                lit(false).as(DELETED_FLAG),
                lit(false).as(DIRTY_FLAG),
                col("self_service_device_num").as(SELF_SERVICE_DEVICE_SELF_SERVICE_DEVICE_NUM),
                col("self_service_device_iinventory_num").as(SELF_SERVICE_DEVICE_SELF_SERVICE_DEVICE_IINVENTORY_NUM),
                col("self_service_device_serial_num").as(SELF_SERVICE_DEVICE_SELF_SERVICE_DEVICE_SERIAL_NUM),
                col("mcc_code").as(SELF_SERVICE_DEVICE_MCC_CODE),
                col("merchant_num").as(SELF_SERVICE_DEVICE_MERCHANT_NUM),
                col("cashless_pay_flag").as(SELF_SERVICE_DEVICE_CASHLESS_PAY_FLAG),
                col("reg_dttm").as(SELF_SERVICE_DEVICE_REG_DTTM),
                // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
                col("sid").as(SELF_SERVICE_DEVICE_SELF_SERVICE_DEVICE_SID),
                col("sid").as(SELF_SERVICE_DEVICE_SID),
                lit(SHORT_PRODUCT_CODE).as(SELF_SERVICE_DEVICE_SELF_SERVICE_DEVICE_DP_CODE)
            ).distinct();

        Dataset<Row> result = addSk(ssd, SELFSERVICEDEVICE, Collections.singletonList("@self_service_device"));

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
