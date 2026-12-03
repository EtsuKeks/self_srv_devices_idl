package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Collections;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_GEO_POINT;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.GEOPOINT;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class GeoPointTransformation extends BaseTransformation {

    public static final String CODE = GEOPOINT;

    public GeoPointTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.geo_point.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_geo_point — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> geo = readTable(STG_SCHEMA, CHG_GEO_POINT);
        geo = geo
            .select(
                lit(false).as(DELETED_FLAG),
                lit(false).as(DIRTY_FLAG),
                col("latitude_val").as(GEO_POINT_LATITUDE_VAL),
                col("longitude_val").as(GEO_POINT_LONGITUDE_VAL),
                col("sid").as(GEO_POINT_SID),
                // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
                col("sid").as(GEO_POINT_GEO_POINT_SID),
                lit(SHORT_PRODUCT_CODE).as(GEO_POINT_GEO_POINT_DP_CODE)
            ).distinct();

        Dataset<Row> result = addSk(geo, GEOPOINT, Collections.singletonList("@geo_point"));

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
