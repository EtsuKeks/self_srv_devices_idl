package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Collections;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_OKTMO2;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.OKTMO2;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class Oktmo2Transformation extends BaseTransformation {

    public static final String CODE = OKTMO2;

    public Oktmo2Transformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.oktmo2.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_oktmo2 — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> type = readTable(STG_SCHEMA, CHG_OKTMO2);
        type = type
            .select(
                lit(false).as(DELETED_FLAG),
                lit(false).as(DIRTY_FLAG),
                col("oktmo2_code").as(OKTMO2_CODE),
                lit(SHORT_PRODUCT_CODE).as(OKTMO2_OKTMO2_DP_CODE),
                // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
                col("oktmo2_sid").as(OKTMO2_OKTMO2_SID),
                col("oktmo2_sid").as(OKTMO2_SID)
            ).distinct();

        Dataset<Row> result = addSk(type, OKTMO2, Collections.singletonList("@oktmo2"));

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
