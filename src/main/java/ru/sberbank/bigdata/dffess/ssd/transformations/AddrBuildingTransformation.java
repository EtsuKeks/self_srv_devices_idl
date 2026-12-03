package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Arrays;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.when;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.SsdConstant.DWSA_IDL;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.ADDRBUILDING;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_ADDR_BUILDING;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class AddrBuildingTransformation extends BaseTransformation {

    public static final String CODE = ADDRBUILDING;

    public AddrBuildingTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.addr_building.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_addr_building — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> addrbuilding = readTable(STG_SCHEMA, CHG_ADDR_BUILDING);

        addrbuilding = addrbuilding.select(
            lit(false).as(DELETED_FLAG),
            lit(false).as(DIRTY_FLAG),
            col("addr_building_sid").as(ADDR_BUILDING_SID),
            // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
            when(col("as_house_types_sid_gold").isNotNull(), col("as_house_types_sid_gold"))
                .otherwise(col("as_house_types_sid")).as(ADDR_BUILDING_AS_HOUSE_TYPES_SID),
            when(col("as_house_types_sid_gold").isNotNull(), lit(DWSA_IDL))
                .otherwise(lit(SHORT_PRODUCT_CODE)).as(ADDR_BUILDING_AS_HOUSE_TYPES_DP_CODE),
            col("addr_sid").as(ADDR_BUILDING_ADDR_SID),
            lit(SHORT_PRODUCT_CODE).as(ADDR_BUILDING_ADDR_DP_CODE),
            col("addr_building_sid").as(ADDR_BUILDING_ADDR_BUILDING_SID),
            col("addr_building_num").as(ADDR_BUILDING_ADDR_BUILDING_NUM),
            lit(SHORT_PRODUCT_CODE).as(ADDR_BUILDING_ADDR_BUILDING_DP_CODE)
        ).distinct();

        Dataset<Row> result = addSk(addrbuilding, ADDRBUILDING,
            Arrays.asList("@addr_building", "@addr", "@as_house_types"));

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
