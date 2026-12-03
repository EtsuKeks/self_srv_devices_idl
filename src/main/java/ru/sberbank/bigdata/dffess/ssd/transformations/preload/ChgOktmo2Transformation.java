package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_ADDR;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_OKTMO2;

public class ChgOktmo2Transformation extends BaseTransformation {

    public static final String CODE = CHG_OKTMO2;

    public ChgOktmo2Transformation(App app) {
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
            "    oktmo2_code, " +
            "    oktmo2_sid " +
            "from  " +
            "    " + STG_SCHEMA + "." + CHG_ADDR + " " +
            "where " +
            "    oktmo2_sid_gold is null and oktmo2_sid is not null ";
    }
}
