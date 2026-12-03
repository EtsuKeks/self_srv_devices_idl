package ru.sberbank.bigdata.dffess.ssd.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import java.util.Arrays;
import java.util.List;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.when;
import static ru.sberbank.bigdata.dffess.ssd.constant.ColumnsName.*;
import static ru.sberbank.bigdata.dffess.ssd.constant.SsdConstant.RDM_IDL_SPARK;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.ADDR;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_ADDR;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;

public class AddrTransformation extends BaseTransformation {

    public static final String CODE = ADDR;

    public AddrTransformation(App app) {
        super(app, CODE, "usl_self_srv_devices_idl.addr.hub");
    }

    @Override
    public void run() {
        // В RT-FW чтение источников (read) и запись наборов (publish) идут по meta. chg_addr — наша промежуточная таблица в stg,
        // в meta её нет, поэтому читаем её напрямую.
        Dataset<Row> addr = readTable(STG_SCHEMA, CHG_ADDR);

        addr = addr.select(
            lit(false).as(DELETED_FLAG),
            lit(false).as(DIRTY_FLAG),
            col("addr_src_txt").as(ADDR_SRC_TXT),
            col("addr_idx_num").as(ADDR_IDX_NUM),
            col("sid").as(ADDR_SID),
            // *_sid — натуральный ключ из источника; addSk отдаёт его в ССК и заменяет на суррогатный *_sk подчищая *_sid после себя.
            when(col("rus_fed_subj_sid_gold").isNotNull(), col("rus_fed_subj_sid_gold"))
                .otherwise(col("rus_fed_subj_sid")).as(ADDR_RUS_FED_SUBJ_SID),
            col("fias_rgn_type_sid").as(ADDR_FIAS_RGN_TYPE_SID),
            col("reg_addr_name").as(ADDR_REG_ADDR_NAME),
            col("district_name").as(ADDR_DISTRICT_NAME),
            col("fias_district_type_sid").as(ADDR_FIAS_DISTRICT_TYPE_SID),
            col("city_name").as(ADDR_CITY_NAME),
            col("fias_city_type_sid").as(ADDR_FIAS_CITY_TYPE_SID),
            col("locty_name").as(ADDR_LOCTY_NAME),
            col("fias_locty_type_sid").as(ADDR_FIAS_LOCTY_TYPE_SID),
            col("street_name").as(ADDR_STREET_NAME),
            col("fias_street_type_sid").as(ADDR_FIAS_STREET_TYPE_SID),
            col("kladr_code").as(ADDR_KLADR_CODE),
            col("fias_code").as(ADDR_FIAS_CODE),
            when(col("okato2_sid_gold").isNotNull(), col("okato2_sid_gold"))
                .otherwise(col("okato2_sid")).as(ADDR_OKATO2_SID),
            col("addr_sid").as(ADDR_ADDR_SID),
            when(col("oktmo2_sid_gold").isNotNull(), col("oktmo2_sid_gold"))
                .otherwise(col("oktmo2_sid")).as(ADDR_ADDR_OKTMO2_SID),
            when(col("cntry_sid_gold").isNotNull(), col("cntry_sid_gold"))
                .otherwise(col("cntry_sid")).as(ADDR_CNTRY_SID),
            when(col("cntry_sid_gold").isNotNull(), lit(RDM_IDL_SPARK))
                .otherwise(SHORT_PRODUCT_CODE).as(ADDR_ADDR_CNTRY_DP_CODE),
            lit(SHORT_PRODUCT_CODE).as(ADDR_ADDR_DP_CODE),
            when(col("oktmo2_sid_gold").isNotNull(), lit(RDM_IDL_SPARK))
                .otherwise(SHORT_PRODUCT_CODE).as(ADDR_ADDR_OKTMO2_DP_CODE),
            lit(SHORT_PRODUCT_CODE).as(ADDR_FIAS_CITY_TYPE_DP_CODE),
            lit(SHORT_PRODUCT_CODE).as(ADDR_FIAS_DISTRICT_TYPE_DP_CODE),
            lit(SHORT_PRODUCT_CODE).as(ADDR_FIAS_LOCTY_TYPE_DP_CODE),
            lit(SHORT_PRODUCT_CODE).as(ADDR_FIAS_RGN_TYPE_DP_CODE),
            lit(SHORT_PRODUCT_CODE).as(ADDR_FIAS_STREET_TYPE_DP_CODE),
            when(col("okato2_sid_gold").isNotNull(), lit(RDM_IDL_SPARK))
                .otherwise(SHORT_PRODUCT_CODE).as(ADDR_OKATO2_DP_CODE),
            when(col("rus_fed_subj_sid_gold").isNotNull(), lit(RDM_IDL_SPARK))
                .otherwise(SHORT_PRODUCT_CODE).as(ADDR_RUS_FED_SUBJ_DP_CODE)
        ).distinct();

        List<String> attributes = Arrays.asList(
            "@addr", "@rus_fed_subj", "@fias_rgn_type", "@fias_district_type", "@fias_city_type",
            "@fias_locty_type", "@fias_street_type", "@okato2", "addr@oktmo2", "@cntry"
        );
        Dataset<Row> result = addSk(addr, ADDR, attributes);

        // Просто вызвать publish нельзя даже с пропатченным RT-FW: до его патча публикатор молча выбросит колонку с другим типом.
        // Поэтому сначала приводим и проверяем типы и ключи версии в своем собственном методе.
        // Там же вдобавок публикуем статистики в CTL: помечаем набор изменённым, и по этой пометке RT-FW их публикует.
        publishChecked(result);
    }
}
