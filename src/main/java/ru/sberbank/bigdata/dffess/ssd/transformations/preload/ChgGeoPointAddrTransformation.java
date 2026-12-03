package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_GEO_POINT_ADDR;

public class ChgGeoPointAddrTransformation extends BaseTransformation {

    public static final String CODE = CHG_GEO_POINT_ADDR;

    public ChgGeoPointAddrTransformation(App app) {
        super(app, CODE);
    }

    @Override
    public void run() {
        SparkSession spark = SparkSession.active();
        Dataset<Row> preselect = spark.sql(getPreselectSQL()).distinct();
        PreloadSupport.writeStgTable(STG_SCHEMA, CODE, preselect);
    }

    public static String getPreselectSQL() {
        return "SELECT " +
                "  geo_point.sid AS geo_point_sid, " +
                "  addr.sid AS addr_sid, " +
                "  geo_point_addr.sid AS geo_point_addr_sid " +
                "FROM " +
                "  ( " +
                "    SELECT " +
                "      DISTINCT * " +
                "    FROM " +
                "      usl_self_srv_devices_ndl_parus_snp.geo_point_addr AS geo_point_addr " +
                "    WHERE " +
                "      p1month = '999912' " +
                "  ) geo_point_addr " +
                "  LEFT JOIN ( " +
                "    SELECT " +
                "      DISTINCT * " +
                "    FROM " +
                "      usl_self_srv_devices_ndl_parus_snp.geo_point AS geo_point " +
                "    WHERE " +
                "      NOT COALESCE(deleted_flag, FALSE) " +
                "  ) geo_point ON geo_point_addr.geo_point_sk = geo_point.geo_point_sk " +
                "  LEFT JOIN ( " +
                "    SELECT " +
                "      DISTINCT * " +
                "    FROM " +
                "      usl_self_srv_devices_ndl_parus_snp.addr AS addr " +
                "    WHERE " +
                "      NOT COALESCE(deleted_flag, FALSE) " +
                "  ) addr ON geo_point_addr.addr_sk = addr.addr_sk";
    }
}
