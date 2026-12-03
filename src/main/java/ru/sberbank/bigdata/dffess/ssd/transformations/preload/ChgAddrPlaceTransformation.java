package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_ADDR_PLACE;

public class ChgAddrPlaceTransformation extends BaseTransformation {

    public static final String CODE = CHG_ADDR_PLACE;

    public ChgAddrPlaceTransformation(App app) {
        super(app, CODE);
    }

    @Override
    public void run() {
        SparkSession spark = SparkSession.active();
        Dataset<Row> preselect = spark.sql(getPreselectSQL()).distinct();
        PreloadSupport.writeStgTable(STG_SCHEMA, CODE, preselect);
    }

    public static String getPreselectSQL() {
        return "select  " +
            "    addr.sid as addr_sid, " +
            "    addr_place.addr_place_access_for_disable_flag, " +
            "    addr_place.addr_place_name, " +
            "    addr_place.addr_place_stock_flag, " +
            "    addr_place.addr_place_div_flag, " +
            "    addr_place.addr_place_public_flag, " +
            "    addr_place.sid as addr_place_sid " +
            "from ( " +
            "    select " +
            "        distinct * " +
            "    from  " +
            "        usl_self_srv_devices_ndl_parus_snp.addr_place as addr_place WHERE NOT COALESCE(deleted_flag, FALSE) " +
            ") addr_place " +
            "left join ( " +
            "    select  " +
            "        distinct * " +
            "    from  " +
            "        usl_self_srv_devices_ndl_parus_snp.addr as addr WHERE NOT COALESCE(deleted_flag, FALSE) " +
            ") addr " +
            "    on addr_place.addr_place_addr_sk = addr.addr_sk ";
    }
}
