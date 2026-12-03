package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Collections;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.ASHOUSETYPES;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_AS_HOUSE_TYPES_GOLD;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class AsHouseTypesTransformation extends BaseTransformation {

    public static final String CODE = ASHOUSETYPES;

    public AsHouseTypesTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.as_house_types.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_as_house_types_gold — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> housetype = readTable(STG_SCHEMA, CHG_AS_HOUSE_TYPES_GOLD);

        housetype = housetype.select(
            lit(false).as(DELETED_FLAG),
            lit(false).as(DIRTY_FLAG),
            col("sid").as(AS_HOUSE_TYPES_AS_HOUSE_TYPES_CODE),
            lit(SHORT_PRODUCT_CODE).as(AS_HOUSE_TYPES_AS_HOUSE_TYPES_DP_CODE),
            // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
            col("sid").as(AS_HOUSE_TYPES_AS_HOUSE_TYPES_SID),
            col("sid").as(AS_HOUSE_TYPES_SID)
        ).where(col("sid_gold").isNull()).distinct();

        Dataset<Row> result = addSk(housetype, ASHOUSETYPES, Collections.singletonList("@as_house_types"));

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
