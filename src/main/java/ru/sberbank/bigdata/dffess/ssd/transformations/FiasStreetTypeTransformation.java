package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Collections;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_FIASSTREETTYPE;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.FIASSTREETTYPE;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class FiasStreetTypeTransformation extends BaseTransformation {

    public static final String CODE = FIASSTREETTYPE;

    public FiasStreetTypeTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.fias_street_type.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_fias_street_type — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> type = readTable(STG_SCHEMA, CHG_FIASSTREETTYPE);
        type = type
            .select(
                lit(false).as(DELETED_FLAG),
                lit(false).as(DIRTY_FLAG),
                col("fias_street_type_code").as(FIAS_STREET_TYPE_FIAS_STREET_TYPE_CODE),
                lit(SHORT_PRODUCT_CODE).as(FIAS_STREET_TYPE_FIAS_STREET_TYPE_DP_CODE),
                col("fias_street_type_name").as(FIAS_STREET_TYPE_FIAS_STREET_TYPE_NAME),
                // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
                col("fias_street_type_sid").as(FIAS_STREET_TYPE_FIAS_STREET_TYPE_SID),
                col("fias_street_type_sid").as(FIAS_STREET_TYPE_SID)
            ).distinct();

        Dataset<Row> result = addSk(type, FIASSTREETTYPE, Collections.singletonList("@fias_street_type"));

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
