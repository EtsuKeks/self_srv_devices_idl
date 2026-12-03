package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.dffess.ssd.common.LoadDate;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Collections;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.date_sub;
import static org.apache.spark.sql.functions.lit;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.ASAPARTMENTTYPESH;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_AS_APARTMENT_TYPES_GOLD;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;
import static ru.sberbank.bigdata.sl.rt.core.Constants.END_DT_FIELD_NAME;
import static ru.sberbank.bigdata.sl.rt.core.Constants.MINUS_INFINITY_DT;
import static ru.sberbank.bigdata.sl.rt.core.Constants.PLUS_INFINITY_DT;
import static ru.sberbank.bigdata.sl.rt.core.Constants.START_DT_FIELD_NAME;

public class AsApartmentTypesHTransformation extends BaseTransformation {

    public static final String CODE = ASAPARTMENTTYPESH;

    public AsApartmentTypesHTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.as_apartment_types.sat=h");
    }

    @Override
    public void run() {
        // Дата загрузки этого шага.
        LoadDate.start();
        try {
            // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_as_apartment_types_gold — наша промежуточная таблица в stg,
            // в meta её нет, поэтому читаем её напрямую.
            Dataset<Row> aparth = readTable(STG_SCHEMA, CHG_AS_APARTMENT_TYPES_GOLD);

            aparth = aparth.select(
                lit(false).as(DELETED_FLAG),
                col("sid").as(AS_APARTMENT_TYPES_H_AS_APARTMENT_TYPES_DESC_TXT),
                lit(SHORT_PRODUCT_CODE).as(AS_APARTMENT_TYPES_H_AS_APARTMENT_TYPES_DP_CODE),
                // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
                col("sid").as(AS_APARTMENT_TYPES_H_AS_APARTMENT_TYPES_SID)
            ).where(col("sid_gold").isNull()).distinct();

            Dataset<Row> result = addSk(aparth, ASAPARTMENTTYPESH, Collections.singletonList("@as_apartment_types"));

            // Технические колонки (ctl_loading, ctl_validfrom и др.) — не наши: RT-FW выбрасывает их из входа и ставит сам.
            // Даты версии — наши: публикатор требует их во входе. Заполняем их так же, как загрузчик ESSA-версии витрины:
            // start_dt: INIT — 1900-01-01, INCR — день загрузки − 1; end_dt — 9999-12-31 в обоих режимах.
            result = result
                .withColumn(START_DT_FIELD_NAME, getApp().ctx().getLoadMode() == App.LoadMode.INCREMENT
                                                 ? date_sub(lit(LoadDate.sqlDate()), 1)
                                                 : lit(MINUS_INFINITY_DT).cast("date"))
                .withColumn(END_DT_FIELD_NAME, lit(PLUS_INFINITY_DT).cast("date"));

            // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
            // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
            // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
            publishChecked(result);
        } finally {
            LoadDate.clear();
        }
    }
}
