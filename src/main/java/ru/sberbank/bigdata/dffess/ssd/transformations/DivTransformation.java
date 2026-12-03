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
import static ru.sberbank.bigdata.dffess.ssd.constant.SsdConstant.VSPC_IDL;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_DIV;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.DIV;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class DivTransformation extends BaseTransformation {

    public static final String CODE = DIV;

    public DivTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.div.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_div_ — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> div = readTable(STG_SCHEMA, CHG_DIV);

        div = div.select(
            lit(false).as(DELETED_FLAG),
            lit(false).as(DIRTY_FLAG),
            col("div_code").as(DIV__CODE),
            when(col("vspc_sid").isNotNull(), col("vspc_sid")).otherwise(col("div_sid")).as(DIV__SID),
            // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
            when(col("vspc_sid").isNotNull(), col("vspc_sid")).otherwise(col("div_sid")).as(DIV__DIV_SID),
            col("legal_addr_sid").as(DIV__LEGAL_ADDR_SID),
            lit(SHORT_PRODUCT_CODE).as(DIV__LEGAL_ADDR_DP_CODE),
            when(col("vspc_sid").isNotNull(), lit(VSPC_IDL)).otherwise(SHORT_PRODUCT_CODE).as(DIV__DIV_DP_CODE)
        ).distinct();

        Dataset<Row> result = addSk(div, DIV, Arrays.asList("@div", "legal@addr"));

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
