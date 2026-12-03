package ru.sberbank.bigdata.dffess.ssd.constant;

import ru.sberbank.bigdata.sl.rt.core.App;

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
    public static final String DEFAULT_STARTING_BUSINESS_DATE = "2019-01-01";

    private SsdConstant() {
    }

    public static int parseIncrementDepthDays(App app) {
        String raw = trimOrEmpty(app.ctx().getProperty(PARAM_INCREMENT_DEPTH_DAYS, ""));
        if (raw.isEmpty()) {
            return DEFAULT_INCREMENT_DEPTH_DAYS;
        }
        int depth;
        try {
            depth = Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            throw fail("Параметр CTL " + PARAM_INCREMENT_DEPTH_DAYS + " = '" + raw
                + "' должен быть целым числом >= 1", e);
        }
        if (depth < 1) {
            throw fail("Параметр CTL " + PARAM_INCREMENT_DEPTH_DAYS + " = " + depth
                + " должен быть >= 1");
        }
        return depth;
    }

    public static String parseStartingBusinessDate(App app) {
        return parseIsoDateParam(app, PARAM_STARTING_BUSINESS_DATE, DEFAULT_STARTING_BUSINESS_DATE);
    }

    private static String parseIsoDateParam(App app, String paramName, String defaultValue) {
        String raw = trimOrEmpty(app.ctx().getProperty(paramName, ""));
        String value = raw.isEmpty() ? defaultValue : raw;
        try {
            return LocalDate.parse(value).toString();
        } catch (DateTimeParseException e) {
            throw fail("Параметр CTL " + paramName + " = '" + value + "' должен быть датой в формате yyyy-MM-dd", e);
        }
    }

    private static String trimOrEmpty(String s) {
        return s == null ? "" : s.trim();
    }
}
