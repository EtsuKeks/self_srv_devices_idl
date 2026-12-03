package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Arrays;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.ADDRPLACE;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_ADDR_PLACE;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class AddrPlaceTransformation extends BaseTransformation {

    public static final String CODE = ADDRPLACE;

    public AddrPlaceTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.addr_place.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_addr_place — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> addrPlace = readTable(STG_SCHEMA, CHG_ADDR_PLACE);

        addrPlace = addrPlace.select(
            lit(false).as(DELETED_FLAG),
            lit(false).as(DIRTY_FLAG),
            // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
            col("addr_sid").as(ADDR_PLACE_ADDR_SID),
            col("addr_place_access_for_disable_flag").as(ADDR_PLACE_ADDR_PLACE_ACCESS_FOR_DISABLE_FLAG),
            col("addr_place_name").as(ADDR_PLACE_ADDR_PLACE_NAME),
            col("addr_place_stock_flag").as(ADDR_PLACE_ADDR_PLACE_STOCK_FLAG),
            col("addr_place_div_flag").as(ADDR_PLACE_ADDR_PLACE_DIV_FLAG),
            col("addr_place_public_flag").as(ADDR_PLACE_ADDR_PLACE_PUBLIC_FLAG),
            col("addr_place_sid").as(ADDR_PLACE_SID),
            col("addr_place_sid").as(ADDR_PLACE_ADDR_PLACE_SID),
            lit(SHORT_PRODUCT_CODE).as(ADDR_PLACE_ADDR_PLACE_ADDR_DP_CODE),
            lit(SHORT_PRODUCT_CODE).as(ADDR_PLACE_ADDR_PLACE_DP_CODE)
        ).distinct();

        Dataset<Row> result = addSk(addrPlace, ADDRPLACE, Arrays.asList("@addr_place", "addr_place@addr"));

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
