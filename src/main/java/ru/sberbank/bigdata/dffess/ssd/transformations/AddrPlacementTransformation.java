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
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.ADDRPLACEMENT;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_ADDR_PLACEMENT;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class AddrPlacementTransformation extends BaseTransformation {

    public static final String CODE = ADDRPLACEMENT;

    public AddrPlacementTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.addr_placement.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_addr_placement — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> addrplacement = readTable(STG_SCHEMA, CHG_ADDR_PLACEMENT);

        addrplacement = addrplacement.select(
            lit(false).as(DELETED_FLAG),
            lit(false).as(DIRTY_FLAG),
            col("addr_placement_sid").as(ADDR_PLACEMENT_SID),
            // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
            when(col("as_apartment_types_sid_gold").isNotNull(), col("as_apartment_types_sid_gold"))
                .otherwise(col("as_apartment_types_sid")).as(ADDR_PLACEMENT_AS_APARTMENT_TYPES_SID),
            when(col("as_apartment_types_sid_gold").isNotNull(), lit(DWSA_IDL))
                .otherwise(lit(SHORT_PRODUCT_CODE)).as(ADDR_PLACEMENT_AS_APARTMENT_TYPES_DP_CODE),
            col("addr_sid").as(ADDR_PLACEMENT_ADDR_SID),
            col("addr_placement_sid").as(ADDR_PLACEMENT_ADDR_PLACEMENT_SID),
            col("addr_placement_num").as(ADDR_PLACEMENT_ADDR_PLACEMENT_NUM),
            lit(SHORT_PRODUCT_CODE).as(ADDR_PLACEMENT_ADDR_PLACEMENT_DP_CODE),
            lit(SHORT_PRODUCT_CODE).as(ADDR_PLACEMENT_ADDR_DP_CODE)
        ).distinct();

        Dataset<Row> result = addSk(addrplacement, ADDRPLACEMENT,
            Arrays.asList("@addr_placement", "@addr", "@as_apartment_types"));

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
