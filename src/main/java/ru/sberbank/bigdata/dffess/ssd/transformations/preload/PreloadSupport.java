package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;

import java.util.Arrays;

import static ru.sberbank.bigdata.dffess.ssd.compat.CompatSupport.writeWorkTable;
import static ru.sberbank.bigdata.dffess.ssd.compat.guard.PublishPreconditions.alignTypes;

// Общая запись staging-таблиц preload: выравнивание набора колонок по DDL, проверка типов (fail fast) и перезапись.
final class PreloadSupport {

    private PreloadSupport() {
    }

    static void writeStgTable(String stgSchema, String tableName, Dataset<Row> preselect) {
        String fullTable = stgSchema + "." + tableName;
        Column[] tableColumns = Arrays.stream(SparkSession.active().table(fullTable).columns())
            .map(functions::col).toArray(Column[]::new);

        // Рабочие stg-таблицы пересобираются целиком на каждой загрузке, без партиций и истории, поэтому
        // пишем как все рабочие таблицы — способом RT-FW. alignTypes добавлен, хоть таблица и рабочая, ради fail fast:
        // здесь в витрину входят данные источника, и смена типа в источнике должна ронять загрузку сразу, на первом
        // шаге (как в ESSA-версии), а не расходиться молча неявными приведениями в остальных таблицах или всплывать
        // позже при публикации.
        writeWorkTable(stgSchema, tableName, alignTypes(preselect.select(tableColumns), fullTable));
    }
}
