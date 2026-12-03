package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_AS_APARTMENT_TYPES_GOLD;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_TYPE_MAPPING;

public class ChgAsApartmentTypesGoldTransformation extends BaseTransformation {

    public static final String CODE = CHG_AS_APARTMENT_TYPES_GOLD;

    public ChgAsApartmentTypesGoldTransformation(App app) {
        super(app, CODE);
    }

    @Override
    public void run() {
        SparkSession spark = SparkSession.active();
        Dataset<Row> preselect = spark.sql(getPreselectSQL()).distinct();
        PreloadSupport.writeStgTable(STG_SCHEMA, CODE, preselect);
    }

    public static String getPreselectSQL() {
        return " SELECT  t.sid " +
            "        ,t.as_apartment_types_sk " +
            "        ,t_gold.sid AS sid_gold " +
            "        ,t_gold.as_apartment_types_desc_txt AS as_apartment_types_desc_txt_gold " +
            "        ,t.as_apartment_types_desc_txt " +
            " FROM" +
            " (" +
            "     SELECT  t_temp.as_apartment_types_sk" +
            "            ,coalesce(type_mapping.value_,replace(t_temp.sid,'.','')) AS sid" +
            "            ,t_temp.as_apartment_types_desc_txt " +
            "     FROM" +
            "     (" +
            "         SELECT  aht.as_apartment_types_sk" +
            "                ,aht.sid" +
            "                ,ahth.as_apartment_types_desc_txt" +
            "         FROM usl_self_srv_devices_ndl_parus_snp.as_apartment_types AS aht" +
            "         INNER JOIN usl_self_srv_devices_ndl_parus_snp.as_apartment_types_h AS ahth" +
            "         ON aht.as_apartment_types_sk = ahth.as_apartment_types_sk AND current_date() BETWEEN ahth.start_dt AND ahth.end_dt" +
            "         WHERE NOT COALESCE(aht.deleted_flag, FALSE) " +
            "     ) AS t_temp" +
            "     LEFT JOIN " + STG_SCHEMA + "." + CHG_TYPE_MAPPING + " AS type_mapping" +
            "     ON trim(lower(type_mapping.key_)) = trim(replace(lower(t_temp.sid), '.', ''))" +
            " ) AS t" +
            " LEFT JOIN" +
            " (" +
            "     SELECT  aht.as_apartment_types_sk" +
            "            ,aht.sid" +
            "            ,ahth.as_apartment_types_desc_txt" +
            "     FROM usl_dwsa_idl_snp.as_apartment_types AS aht" +
            "     INNER JOIN usl_dwsa_idl_snp.as_apartment_types_h AS ahth" +
            "     ON aht.as_apartment_types_sk = ahth.as_apartment_types_sk AND current_date() BETWEEN ahth.start_dt AND ahth.end_dt" +
            "     WHERE NOT COALESCE(aht.deleted_flag, FALSE) " +
            " ) AS t_gold" +
            " ON t.sid = t_gold.as_apartment_types_desc_txt";
    }
}
