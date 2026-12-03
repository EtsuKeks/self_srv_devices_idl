package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_FIASDISTRICTTYPE;

public class ChgFiasDistrictTypeTransformation extends BaseTransformation {

    public static final String CODE = CHG_FIASDISTRICTTYPE;

    public ChgFiasDistrictTypeTransformation(App app) {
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
                "    fias_district_type_code, " +
                "    fias_district_type_name, " +
                "    fias_district_type.sid as fias_district_type_sid " +
                "from ( " +
                "    select " +
                "        distinct * " +
                "    from  " +
                "         usl_self_srv_devices_ndl_parus_snp.fias_district_type as fias_district_type WHERE NOT COALESCE(deleted_flag, FALSE) " +
                ") fias_district_type ";
    }
}
