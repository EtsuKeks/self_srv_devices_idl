package ru.sberbank.bigdata.dffess.ssd.constant;

public final class TablesName {

    // target
    public static final String ADDR = "addr";
    public static final String ADDRBUILDING = "addr_building";
    public static final String ADDRPLACE = "addr_place";
    public static final String ADDRPLACEMENT = "addr_placement";

    public static final String ASAPARTMENTTYPES = "as_apartment_types";
    public static final String ASAPARTMENTTYPESH = "as_apartment_types_h";
    public static final String ASHOUSETYPES = "as_house_types";
    public static final String ASHOUSETYPESH = "as_house_types_h";

    public static final String CNTRY = "cntry";
    public static final String CRNCY = "crncy";

    // Имя сущности без хвостового '_' (таблица в Hive — div_), используется в CODE и addSk.
    public static final String DIV = "div";
    public static final String DIVH = "div_h";

    public static final String FIASCITYTYPE = "fias_city_type";
    public static final String FIASDISTRICTTYPE = "fias_district_type";
    public static final String FIASLOCTYTYPE = "fias_locty_type";
    public static final String FIASRGNTYPE = "fias_rgn_type";
    public static final String FIASSTREETTYPE = "fias_street_type";

    public static final String GEOPOINT = "geo_point";
    public static final String GEOPOINTADDR = "geo_point_addr";

    public static final String OKATO2 = "okato2";
    public static final String OKTMO2 = "oktmo2";
    public static final String RUSFEDSUBJ = "rus_fed_subj";

    public static final String SELFSERVICEDEVICE = "self_service_device";
    public static final String SELFSERVICEDEVICECONDITION = "self_service_device_condition";
    public static final String SELFSERVICEDEVICECURRENCY = "self_service_device_currency";
    public static final String SELFSERVICEDEVICEH = "self_service_device_h";
    public static final String SELFSERVICEDEVICEMODEL = "self_service_device_model";
    public static final String SELFSERVICEDEVICESTATUS = "self_service_device_status";
    public static final String SELFSERVICEDEVICETYPE = "self_service_device_type";

    public static final String TRANS = "trans";

    // staging (usl_self_srv_devices_idl_stg)
    public static final String CHG_ADDR = "chg_addr";
    public static final String CHG_ADDR_BUILDING = "chg_addr_building";
    public static final String CHG_ADDR_PLACE = "chg_addr_place";
    public static final String CHG_ADDR_PLACEMENT = "chg_addr_placement";

    public static final String CHG_AS_APARTMENT_TYPES_GOLD = "chg_as_apartment_types_gold";
    public static final String CHG_AS_HOUSE_TYPES_GOLD = "chg_as_house_types_gold";

    public static final String CHG_CNTRY = "chg_cntry";
    public static final String CHG_CRNCY = "chg_crncy";
    public static final String CHG_CRNCY_DIRTY = "chg_crncy_dirty";

    public static final String CHG_DIV = "chg_div_";
    public static final String CHG_DIV_H = "chg_div_h";

    public static final String CHG_FIASCITYTYPE = "chg_fias_city_type";
    public static final String CHG_FIASDISTRICTTYPE = "chg_fias_district_type";
    public static final String CHG_FIASLOCTYTYPE = "chg_fias_locty_type";
    public static final String CHG_FIASRGNTYPE = "chg_fias_rgn_type";
    public static final String CHG_FIASSTREETTYPE = "chg_fias_street_type";

    public static final String CHG_GEO_POINT = "chg_geo_point";
    public static final String CHG_GEO_POINT_ADDR = "chg_geo_point_addr";

    public static final String CHG_OKATO2 = "chg_okato2";
    public static final String CHG_OKTMO2 = "chg_oktmo2";
    public static final String CHG_RUSFEDSUBJ = "chg_rus_fed_subj";

    public static final String CHG_SELFSERVICEDEVICE = "chg_self_service_device";
    public static final String CHG_SELFSERVICEDEVICECONDITION = "chg_self_service_device_condition";
    public static final String CHG_SELFSERVICEDEVICECURRENCY = "chg_self_service_device_currency";
    public static final String CHG_SELFSERVICEDEVICEFULL = "chg_self_service_device_full";
    public static final String CHG_SELFSERVICEDEVICEH = "chg_self_service_device_h";
    public static final String CHG_SELFSERVICEDEVICEMODEL = "chg_self_service_device_model";
    public static final String CHG_SELFSERVICEDEVICESTATUS = "chg_self_service_device_status";
    public static final String CHG_SELFSERVICEDEVICETPS = "chg_self_service_device_tps";
    public static final String CHG_SELFSERVICEDEVICETYPE = "chg_self_service_device_type";

    public static final String CHG_TPS = "chg_tps";
    public static final String CHG_TYPE_MAPPING = "chg_type_mapping";

    private TablesName() {
    }
}
