package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Collections;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_CNTRY;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CNTRY;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class CntryTransformation extends BaseTransformation {

    public static final String CODE = CNTRY;

    public CntryTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.cntry.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_cntry — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> cntry = readTable(STG_SCHEMA, CHG_CNTRY);

        cntry = cntry.select(
            lit(false).as(DELETED_FLAG),
            lit(false).as(DIRTY_FLAG),
            lit(SHORT_PRODUCT_CODE).as(CNTRY_CNTRY_DP_CODE),
            // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
            col("cntry_sid").as(CNTRY_CNTRY_SID),
            col("cntry_digital_code").as(CNTRY_DIGITAL_CODE),
            col("cntry_sid").as(CNTRY_SID)
        ).distinct();

        Dataset<Row> result = addSk(cntry, CNTRY, Collections.singletonList("@cntry"));

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
