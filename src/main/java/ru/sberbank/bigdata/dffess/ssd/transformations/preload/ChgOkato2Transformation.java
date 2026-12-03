package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_ADDR;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_OKATO2;

public class ChgOkato2Transformation extends BaseTransformation {

    public static final String CODE = CHG_OKATO2;

    public ChgOkato2Transformation(App app) {
        super(app, CODE);
    }

    @Override
    public void run() {
        SparkSession spark = SparkSession.active();
        Dataset<Row> preselect = spark.sql(getPreselectSQL()).distinct();
        PreloadSupport.writeStgTable(STG_SCHEMA, CODE, preselect);
    }

    public static String getPreselectSQL() {
        return "select  distinct " +
            "    okato2_code, " +
            "    okato2_sid " +
            "from  " +
            "    " + STG_SCHEMA + "." + CHG_ADDR + " " +
            "where " +
            "    okato2_sid_gold is null and okato2_sid is not null ";
    }
}
