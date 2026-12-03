package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Collections;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_RUSFEDSUBJ;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.RUSFEDSUBJ;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class RusFedSubjTransformation extends BaseTransformation {

    public static final String CODE = RUSFEDSUBJ;

    public RusFedSubjTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.rus_fed_subj.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_rus_fed_subj — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> type = readTable(STG_SCHEMA, CHG_RUSFEDSUBJ);
        type = type
            .select(
                lit(false).as(DELETED_FLAG),
                lit(false).as(DIRTY_FLAG),
                col("rus_fed_subj_code").as(RUS_FED_SUBJ_RUS_FED_SUBJ_CODE),
                lit(SHORT_PRODUCT_CODE).as(RUS_FED_SUBJ_RUS_FED_SUBJ_DP_CODE),
                // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
                col("rus_fed_subj_sid").as(RUS_FED_SUBJ_RUS_FED_SUBJ_SID),
                col("rus_fed_subj_sid").as(RUS_FED_SUBJ_SID)
            ).distinct();

        Dataset<Row> result = addSk(type, RUSFEDSUBJ, Collections.singletonList("@rus_fed_subj"));

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
