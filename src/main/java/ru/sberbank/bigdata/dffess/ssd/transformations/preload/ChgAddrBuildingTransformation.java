package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_ADDR_BUILDING;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_AS_HOUSE_TYPES_GOLD;

public class ChgAddrBuildingTransformation extends BaseTransformation {

    public static final String CODE = CHG_ADDR_BUILDING;

    public ChgAddrBuildingTransformation(App app) {
        super(app, CODE);
    }

    @Override
    public void run() {
        SparkSession spark = SparkSession.active();
        Dataset<Row> preselect = spark.sql(getPreselectSQL()).distinct();
        PreloadSupport.writeStgTable(STG_SCHEMA, CODE, preselect);
    }

    public static String getPreselectSQL() {
        return " select     " +
            "    chg_as_house_types.sid as as_house_types_sid,   " +
            "    chg_as_house_types.sid_gold as as_house_types_sid_gold, " +
            "    addr.sid as addr_sid,    " +
            "    addr_building.sid as addr_building_sid,    " +
            "    addr_building_num    " +
            "from (    " +
            "    select distinct     " +
            "        sid,    " +
            "        as_house_types_sk,    " +
            "        as_house_types_dp_code,    " +
            "        addr_sk,    " +
            "        addr_building_sk,    " +
            "        addr_building_num,    " +
            "        addr_building_dp_code,    " +
            "        addr_dp_code    " +
            "    from    " +
            "        usl_self_srv_devices_ndl_parus_snp.addr_building as addr_building " +
            "        WHERE NOT COALESCE(deleted_flag, FALSE)   " +
            ") addr_building    " +
            "left join (    " +
            "    select     " +
            "        *    " +
            "    from     " +
            "        usl_self_srv_devices_ndl_parus_snp.addr as addr " +
            "        WHERE NOT COALESCE(deleted_flag, FALSE)   " +
            ") addr    " +
            "    ON addr_building.addr_sk = addr.addr_sk    " +
            "left join     " +
            "    " + STG_SCHEMA + "." + CHG_AS_HOUSE_TYPES_GOLD + " as chg_as_house_types     " +
            "        on  addr_building.as_house_types_sk = chg_as_house_types.as_house_types_sk ";
    }
}
