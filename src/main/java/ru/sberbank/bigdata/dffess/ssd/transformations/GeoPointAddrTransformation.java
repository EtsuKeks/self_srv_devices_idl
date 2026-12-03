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
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_GEO_POINT_ADDR;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.GEOPOINTADDR;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;
import static ru.sberbank.bigdata.sl.rt.core.Constants.END_DT_FIELD_NAME;
import static ru.sberbank.bigdata.sl.rt.core.Constants.MINUS_INFINITY_DT;
import static ru.sberbank.bigdata.sl.rt.core.Constants.PLUS_INFINITY_DT;
import static ru.sberbank.bigdata.sl.rt.core.Constants.START_DT_FIELD_NAME;

public class GeoPointAddrTransformation extends BaseTransformation {

    public static final String CODE = GEOPOINTADDR;

    public GeoPointAddrTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.geo_point&addr.link");
    }

    @Override
    public void run() {
        // Дата загрузки этого шага.
        LoadDate.start();
        try {
            // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_geo_point_addr — наша промежуточная таблица в stg,
            // в meta её нет, поэтому читаем её напрямую.
            Dataset<Row> geoPointAddr = readTable(STG_SCHEMA, CHG_GEO_POINT_ADDR);
            geoPointAddr = geoPointAddr
                .select(
                    lit(false).as(DELETED_FLAG),
                    // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
                    col("geo_point_sid").as(GEO_POINT_ADDR_GEO_POINT_SID),
                    col("addr_sid").as(GEO_POINT_ADDR_ADDR_SID),
                    col("geo_point_addr_sid").as(GEO_POINT_ADDR_SID),
                    col("geo_point_addr_sid").as(GEO_POINT_ADDR_GEO_POINT_ADDR_SID),
                    lit(SHORT_PRODUCT_CODE).as(GEO_POINT_ADDR_ADDR_DP_CODE),
                    lit(SHORT_PRODUCT_CODE).as(GEO_POINT_ADDR_GEO_POINT_ADDR_DP_CODE),
                    lit(SHORT_PRODUCT_CODE).as(GEO_POINT_ADDR_GEO_POINT_DP_CODE)
                ).distinct();

            Dataset<Row> result = addSk(geoPointAddr, GEOPOINTADDR,
                Arrays.asList("@geo_point", "@addr", "@geo_point_addr"));

            // Технические колонки (ctl_loading, ctl_validfrom и др.) — не наши: RT-FW выбрасывает их из входа и ставит сам.
            // Даты версии — наши: публикатор требует их во входе. Заполняем их так же, как загрузчик ESSA-версии витрины:
            // start_dt: INIT — 1900-01-01, INCR — день загрузки − 1; end_dt — 9999-12-31 в обоих режимах.
            result = result
                .withColumn(START_DT_FIELD_NAME, getApp().ctx().getLoadMode() == App.LoadMode.INCREMENT
                                                 ? date_sub(lit(LoadDate.sqlDate()), 1)
                                                 : lit(MINUS_INFINITY_DT).cast("date"))
                .withColumn(END_DT_FIELD_NAME, lit(PLUS_INFINITY_DT).cast("date"));

            // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом
            // и сразу выйдет на пустом инкременте. Поэтому сначала приводим и проверяем типы и корректно обрабатываем пустой INCR в своем собственном методе.
            // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
            publishChecked(result);
        } finally {
            LoadDate.clear();
        }
    }
}
