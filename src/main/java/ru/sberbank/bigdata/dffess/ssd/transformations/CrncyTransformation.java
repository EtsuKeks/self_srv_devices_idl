package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Collections;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_CRNCY_DIRTY;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CRNCY;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class CrncyTransformation extends BaseTransformation {

    public static final String CODE = CRNCY;

    public CrncyTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.crncy.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_crncy_dirty — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> crncy = readTable(STG_SCHEMA, CHG_CRNCY_DIRTY);

        crncy = crncy.select(
            lit(false).as(DELETED_FLAG),
            lit(false).as(DIRTY_FLAG),
            lit(SHORT_PRODUCT_CODE).as(CRNCY_CRNCY_DP_CODE),
            // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
            col("crncy_sid").as(CRNCY_CRNCY_SID),
            col("crncy_digital_code").as(CRNCY_DIGITAL_CODE),
            col("crncy_sid").as(CRNCY_SID)
        ).distinct();

        Dataset<Row> result = addSk(crncy, CRNCY, Collections.singletonList("@crncy"));

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
