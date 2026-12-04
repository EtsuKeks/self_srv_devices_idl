package ru.sberbank.bigdata.dffess.ssd.constant;

import org.apache.spark.sql.SparkSession;

import java.time.LocalDate;
import java.time.format.DateTimeParseException;

import static ru.sberbank.bigdata.dffess.ssd.compat.CompatSupport.fail;

public final class SsdConstant {

    public static final String RDM_IDL_SPARK = "rdm_idl_spark";
    public static final String DWSA_IDL = "dwsa_idl";
    public static final String VSPC_IDL = "vspc_idl";

    public static final String PARAM_INCREMENT_DEPTH_DAYS = "idl_increment_depth_days";
    public static final String PARAM_STARTING_BUSINESS_DATE = "idl_starting_business_date";

    public static final int DEFAULT_INCREMENT_DEPTH_DAYS = 10;
    public static final String DEFAULT_STARTING_BUSINESS_DATE = "2019-06-01";

    private SsdConstant() {
    }

    public static int parseIncrementDepthDays() {
        String raw = readParam(PARAM_INCREMENT_DEPTH_DAYS);
        if (raw.isEmpty()) {
            return DEFAULT_INCREMENT_DEPTH_DAYS;
        }
        int depth;
        try {
            depth = Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            throw fail("Параметр " + PARAM_INCREMENT_DEPTH_DAYS + " = '" + raw
                + "' должен быть целым числом >= 1", e);
        }
        if (depth < 1) {
            throw fail("Параметр " + PARAM_INCREMENT_DEPTH_DAYS + " = " + depth
                + " должен быть >= 1");
        }
        return depth;
    }

    public static String parseStartingBusinessDate() {
        return parseIsoDateParam(PARAM_STARTING_BUSINESS_DATE, DEFAULT_STARTING_BUSINESS_DATE);
    }

    private static String parseIsoDateParam(String paramName, String defaultValue) {
        String raw = readParam(paramName);
        String value = raw.isEmpty() ? defaultValue : raw;
        try {
            return LocalDate.parse(value).toString();
        } catch (DateTimeParseException e) {
            throw fail("Параметр " + paramName + " = '" + value + "' должен быть датой в формате yyyy-MM-dd", e);
        }
    }

    private static String readParam(String paramName) {
        if (SparkSession.getActiveSession().isDefined()) {
            return trimOrEmpty(SparkSession.getActiveSession().get().conf().get("spark.app." + paramName, ""));
        }
        if (SparkSession.getDefaultSession().isDefined()) {
            return trimOrEmpty(SparkSession.getDefaultSession().get().conf().get("spark.app." + paramName, ""));
        }
        return "";
    }

    private static String trimOrEmpty(String s) {
        return s == null ? "" : s.trim();
    }
}
