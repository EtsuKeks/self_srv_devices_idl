package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_TYPE_MAPPING;

public class ChgTypeMappingTransformation extends BaseTransformation {

    public static final String CODE = CHG_TYPE_MAPPING;

    public ChgTypeMappingTransformation(App app) {
        super(app, CODE);
    }

    @Override
    public void run() {
        SparkSession spark = SparkSession.active();
        Dataset<Row> preselect = spark.sql(getPreselectSQL()).distinct();
        PreloadSupport.writeStgTable(STG_SCHEMA, CODE, preselect);
    }

    public static String getPreselectSQL() {
        return " SELECT 'влад' as key_, 'Владение' as value_ UNION ALL " +
            " SELECT 'владение' as key_, 'Владение' as value_ UNION ALL " +
            " SELECT 'дом' as key_, 'Дом' as value_ UNION ALL " +
            " SELECT 'корп' as key_, 'Корпус' as value_ UNION ALL " +
            " SELECT 'корпус' as key_, 'Корпус' as value_ UNION ALL " +
            " SELECT 'строение' as key_, 'Строение' as value_ UNION ALL " +
            " SELECT 'литер' as key_, 'Литера' as value_ UNION ALL " +
            " SELECT 'литера' as key_, 'Литера' as value_ UNION ALL " +
            " SELECT 'влд' as key_, 'Владение' as value_ UNION ALL " +
            " SELECT 'д' as key_, 'Дом' as value_ UNION ALL " +
            " SELECT 'двлд' as key_, 'Домовладение' as value_ UNION ALL " +
            " SELECT 'зд' as key_, 'Здание' as value_ UNION ALL " +
            " SELECT 'к' as key_, 'Корпус' as value_ UNION ALL " +
            " SELECT 'соор' as key_, 'Сооружение' as value_ UNION ALL " +
            " SELECT 'стр' as key_, 'Строение' as value_ UNION ALL " +
            " SELECT 'пав' as key_, 'Павильон' as value_ UNION ALL " +
            " SELECT 'лит' as key_, 'Литера' as value_ ";
    }
}
