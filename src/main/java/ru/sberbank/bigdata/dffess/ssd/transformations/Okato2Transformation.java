package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Collections;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_OKATO2;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.OKATO2;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class Okato2Transformation extends BaseTransformation {

    public static final String CODE = OKATO2;

    public Okato2Transformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.okato2.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_okato2 — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> type = readTable(STG_SCHEMA, CHG_OKATO2);
        type = type
            .select(
                lit(false).as(DELETED_FLAG),
                lit(false).as(DIRTY_FLAG),
                col("okato2_code").as(OKATO2_FULL_CODE),
                lit(SHORT_PRODUCT_CODE).as(OKATO2_OKATO2_DP_CODE),
                // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
                col("okato2_sid").as(OKATO2_OKATO2_SID),
                col("okato2_sid").as(OKATO2_SID)
            ).distinct();

        Dataset<Row> result = addSk(type, OKATO2, Collections.singletonList("@okato2"));

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
