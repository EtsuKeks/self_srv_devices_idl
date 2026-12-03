package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_ADDR_PLACEMENT;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_AS_APARTMENT_TYPES_GOLD;

public class ChgAddrPlacementTransformation extends BaseTransformation {

    public static final String CODE = CHG_ADDR_PLACEMENT;

    public ChgAddrPlacementTransformation(App app) {
        super(app, CODE);
    }

    @Override
    public void run() {
        SparkSession spark = SparkSession.active();
        Dataset<Row> preselect = spark.sql(getPreselectSQL()).distinct();
        PreloadSupport.writeStgTable(STG_SCHEMA, CODE, preselect);
    }

    public static String getPreselectSQL() {
        return " SELECT  chg_as_apartment_types.sid as as_apartment_types_sid " +
            "        ,chg_as_apartment_types.sid_gold as as_apartment_types_sid_gold " +
            "        ,addr_placement.sid AS addr_placement_sid " +
            "        ,addr.sid AS addr_sid " +
            "        ,addr_placement_num " +
            " FROM " +
            " ( " +
            "     SELECT  distinct sid " +
            "            ,as_apartment_types_sk " +
            "            ,as_apartment_types_dp_code " +
            "            ,addr_sk " +
            "            ,addr_placement_sk " +
            "            ,addr_placement_num " +
            "            ,addr_placement_dp_code " +
            "            ,addr_dp_code " +
            "     FROM usl_self_srv_devices_ndl_parus_snp.addr_placement AS addr_placement WHERE NOT COALESCE(deleted_flag, FALSE) " +
            " ) addr_placement " +
            " LEFT JOIN " +
            " ( " +
            "     SELECT  * " +
            "     FROM usl_self_srv_devices_ndl_parus_snp.addr AS addr WHERE NOT COALESCE(deleted_flag, FALSE) " +
            " ) addr " +
            " ON addr_placement.addr_sk = addr.addr_sk " +
            " LEFT JOIN " + STG_SCHEMA + "." + CHG_AS_APARTMENT_TYPES_GOLD + " AS chg_as_apartment_types " +
            "  on  addr_placement.as_apartment_types_sk = chg_as_apartment_types.as_apartment_types_sk ";
    }
}
