------------------------------------------------------------------------------------------------------------------------
-- Published data snapshot
------------------------------------------------------------------------------------------------------------------------

-- Адрес: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.addr;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.addr (
    addr_dp_code STRING,
    addr_oktmo2_dp_code STRING,
    addr_oktmo2_sk BIGINT,
    addr_sk BIGINT,
    city_name STRING,
    cntry_dp_code STRING,
    cntry_sk BIGINT,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    district_name STRING,
    fias_city_type_dp_code STRING,
    fias_city_type_sk BIGINT,
    fias_code STRING,
    fias_district_type_dp_code STRING,
    fias_district_type_sk BIGINT,
    fias_locty_type_dp_code STRING,
    fias_locty_type_sk BIGINT,
    fias_rgn_type_dp_code STRING,
    fias_rgn_type_sk BIGINT,
    fias_street_type_dp_code STRING,
    fias_street_type_sk BIGINT,
    idx_num STRING,
    kladr_code STRING,
    locty_name STRING,
    okato2_dp_code STRING,
    okato2_sk BIGINT,
    reg_addr_name STRING,
    rus_fed_subj_dp_code STRING,
    rus_fed_subj_sk BIGINT,
    sid STRING,
    src_txt STRING,
    street_name STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/addr';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.addr;

-- Здание/сооружение в адресе: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.addr_building;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.addr_building (
    addr_building_dp_code STRING,
    addr_building_num STRING,
    addr_building_sk BIGINT,
    addr_dp_code STRING,
    addr_sk BIGINT,
    as_house_types_dp_code STRING,
    as_house_types_sk BIGINT,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/addr_building';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.addr_building;

-- Местоположение по адресу: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.addr_place;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.addr_place (
    addr_place_access_for_disable_flag BOOLEAN,
    addr_place_addr_dp_code STRING,
    addr_place_addr_sk BIGINT,
    addr_place_div_flag BOOLEAN,
    addr_place_dp_code STRING,
    addr_place_name STRING,
    addr_place_public_flag BOOLEAN,
    addr_place_sk BIGINT,
    addr_place_stock_flag BOOLEAN,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/addr_place';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.addr_place;

-- Помещение в пределах здания/сооружения в адресе: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.addr_placement;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.addr_placement (
    addr_dp_code STRING,
    addr_placement_dp_code STRING,
    addr_placement_num STRING,
    addr_placement_sk BIGINT,
    addr_sk BIGINT,
    as_apartment_types_dp_code STRING,
    as_apartment_types_sk BIGINT,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/addr_placement';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.addr_placement;

-- Тип адресных объектов уровня Помещение ГАР (ФИАС): hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.as_apartment_types;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.as_apartment_types (
    as_apartment_types_code STRING,
    as_apartment_types_dp_code STRING,
    as_apartment_types_sk BIGINT,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/as_apartment_types';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.as_apartment_types;

-- Тип адресных объектов уровня Помещение ГАР (ФИАС): satellite table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.as_apartment_types_h;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.as_apartment_types_h (
    as_apartment_types_desc_txt STRING,
    as_apartment_types_dp_code STRING,
    as_apartment_types_sk BIGINT,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    end_dt DATE,
    start_dt DATE
)
partitioned by (p1month STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/as_apartment_types_h';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.as_apartment_types_h;

-- Тип адресных объектов уровня Здание (сооружение) ГАР (ФИАС): hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.as_house_types;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.as_house_types (
    as_house_types_code STRING,
    as_house_types_dp_code STRING,
    as_house_types_sk BIGINT,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/as_house_types';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.as_house_types;

-- Тип адресных объектов уровня Здание (сооружение) ГАР (ФИАС): satellite table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.as_house_types_h;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.as_house_types_h (
    as_house_types_desc_txt STRING,
    as_house_types_dp_code STRING,
    as_house_types_sk BIGINT,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    end_dt DATE,
    start_dt DATE
)
partitioned by (p1month STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/as_house_types_h';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.as_house_types_h;

-- Страна мира ОКСМ: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.cntry;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.cntry (
    cntry_dp_code STRING,
    cntry_sk BIGINT,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    digital_code STRING,
    dirty_flag BOOLEAN,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/cntry';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.cntry;

-- Валюта или учетный металл: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.crncy;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.crncy (
    crncy_dp_code STRING,
    crncy_sk BIGINT,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    digital_code STRING,
    dirty_flag BOOLEAN,
    sid STRING,
    type_code STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/crncy';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.crncy;

-- Подразделение территориальной структуры Сбербанка: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.div_;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.div_ (
    code STRING,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    div_dp_code STRING,
    div_sk BIGINT,
    legal_addr_dp_code STRING,
    legal_addr_sk BIGINT,
    parent_div_dp_code STRING,
    parent_div_sk BIGINT,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/div_';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.div_;

-- Подразделение территориальной структуры Сбербанка: satellite table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.div_h;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.div_h (
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    div_dp_code STRING,
    div_name STRING,
    div_sk BIGINT,
    end_dt DATE,
    fact_addr_dp_code STRING,
    fact_addr_sk BIGINT,
    start_dt DATE
)
partitioned by (p1month STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/div_h';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.div_h;

-- Тип города по ФИАС: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.fias_city_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.fias_city_type (
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    fias_city_type_code STRING,
    fias_city_type_dp_code STRING,
    fias_city_type_name STRING,
    fias_city_type_sk BIGINT,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/fias_city_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.fias_city_type;

-- Тип района по ФИАС: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.fias_district_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.fias_district_type (
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    fias_district_type_code STRING,
    fias_district_type_dp_code STRING,
    fias_district_type_name STRING,
    fias_district_type_sk BIGINT,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/fias_district_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.fias_district_type;

-- Тип населённого пункта по ФИАС: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.fias_locty_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.fias_locty_type (
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    fias_locty_type_code STRING,
    fias_locty_type_dp_code STRING,
    fias_locty_type_name STRING,
    fias_locty_type_sk BIGINT,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/fias_locty_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.fias_locty_type;

-- Тип региона по ФИАС: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.fias_rgn_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.fias_rgn_type (
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    fias_rgn_type_code STRING,
    fias_rgn_type_dp_code STRING,
    fias_rgn_type_name STRING,
    fias_rgn_type_sk BIGINT,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/fias_rgn_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.fias_rgn_type;

-- Тип улицы по ФИАС: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.fias_street_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.fias_street_type (
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    fias_street_type_code STRING,
    fias_street_type_dp_code STRING,
    fias_street_type_name STRING,
    fias_street_type_sk BIGINT,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/fias_street_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.fias_street_type;

-- Географическая точка: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.geo_point;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.geo_point (
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    geo_point_dp_code STRING,
    geo_point_sk BIGINT,
    latitude_val STRING,
    longitude_val STRING,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/geo_point';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.geo_point;

-- Географическая точка адреса: link table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.geo_point_addr;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.geo_point_addr (
    addr_dp_code STRING,
    addr_sk BIGINT,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    end_dt DATE,
    deleted_flag BOOLEAN,
    geo_point_addr_dp_code STRING,
    geo_point_addr_sk BIGINT,
    geo_point_dp_code STRING,
    geo_point_sk BIGINT,
    sid STRING,
    start_dt DATE
)
partitioned by (p1month STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/geo_point_addr';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.geo_point_addr;

-- Объект административно-территориального деления ОКАТО: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.okato2;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.okato2 (
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    okato2_dp_code STRING,
    okato2_full_code STRING,
    okato2_sk BIGINT,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/okato2';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.okato2;

-- Муниципальный административно-территориальный объект ОКТМО: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.oktmo2;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.oktmo2 (
    code STRING,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    oktmo2_dp_code STRING,
    oktmo2_sk BIGINT,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/oktmo2';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.oktmo2;

-- Субъект Российской Федерации: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.rus_fed_subj;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.rus_fed_subj (
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    rus_fed_subj_code STRING,
    rus_fed_subj_dp_code STRING,
    rus_fed_subj_sk BIGINT,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/rus_fed_subj';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.rus_fed_subj;

-- Устройство самообслуживания: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device (
    cashless_pay_flag BOOLEAN,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    mcc_code STRING,
    merchant_num STRING,
    reg_dttm TIMESTAMP,
    self_service_device_dp_code STRING,
    self_service_device_iinventory_num STRING,
    self_service_device_num STRING,
    self_service_device_serial_num STRING,
    self_service_device_sk BIGINT,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/self_service_device';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device;

-- Состояние устройств самообслуживания: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_condition;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_condition (
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    self_service_device_condition_code STRING,
    self_service_device_condition_desc_txt STRING,
    self_service_device_condition_dp_code STRING,
    self_service_device_condition_name STRING,
    self_service_device_condition_sk BIGINT,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/self_service_device_condition';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_condition;

-- Наличная валюта устройства самообслуживания: link table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_currency;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_currency (
    crncy_dp_code STRING,
    crncy_sk BIGINT,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    end_dt DATE,
    deleted_flag BOOLEAN,
    self_service_device_currency_dp_code STRING,
    self_service_device_currency_sk BIGINT,
    self_service_device_dp_code STRING,
    self_service_device_sk BIGINT,
    sid STRING,
    start_dt DATE
)
partitioned by (p1month STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/self_service_device_currency';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_currency;

-- Устройство самообслуживания: satellite table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_h;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_h (
    audio_out_flag BOOLEAN,
    barcode_reader_flag BOOLEAN,
    block_flag BOOLEAN,
    cash_accept_module_active_flag BOOLEAN,
    condition_self_service_device_condition_dp_code STRING,
    condition_self_service_device_condition_sk BIGINT,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    div_owner_id_div_dp_code STRING,
    div_owner_id_div_sk BIGINT,
    div_place_id_div_dp_code STRING,
    div_place_id_div_sk BIGINT,
    end_dt DATE,
    model_self_service_device_model_dp_code STRING,
    model_self_service_device_model_sk BIGINT,
    network_addr_val STRING,
    nfc_flag BOOLEAN,
    owner_name STRING,
    self_collection_flag BOOLEAN,
    self_service_device_addr_place_dp_code STRING,
    self_service_device_addr_place_sk BIGINT,
    self_service_device_button_screen_flag BOOLEAN,
    self_service_device_dp_code STRING,
    self_service_device_place_access_interval_schedule_client_txt STRING,
    self_service_device_place_access_interval_schedule_flm_txt STRING,
    self_service_device_place_access_interval_schedule_inkas_txt STRING,
    self_service_device_place_access_interval_schedule_slm_txt STRING,
    self_service_device_portable_flag BOOLEAN,
    self_service_device_sk BIGINT,
    self_service_device_touch_screen_flag BOOLEAN,
    software_version_txt STRING,
    start_dt DATE,
    status_self_service_device_status_dp_code STRING,
    status_self_service_device_status_sk BIGINT
)
partitioned by (p1month STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/self_service_device_h';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_h;

-- Модификация устройств самообслуживания: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_model;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_model (
    cashin_flag BOOLEAN,
    cashout_flag BOOLEAN,
    cashrecycling_flag BOOLEAN,
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    manufacturer_name STRING,
    model_name STRING,
    self_service_device_model_dp_code STRING,
    self_service_device_model_sk BIGINT,
    sid STRING,
    type_self_service_device_type_dp_code STRING,
    type_self_service_device_type_sk BIGINT
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/self_service_device_model';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_model;

-- Статус устройств самообслуживания: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_status;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_status (
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    self_service_device_status_code STRING,
    self_service_device_status_desc_txt STRING,
    self_service_device_status_dp_code STRING,
    self_service_device_status_name STRING,
    self_service_device_status_sk BIGINT,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/self_service_device_status';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_status;

-- Тип устройств самообслуживания: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_type (
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    self_service_device_type_code STRING,
    self_service_device_type_dp_code STRING,
    self_service_device_type_name STRING,
    self_service_device_type_sk BIGINT,
    sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/self_service_device_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.self_service_device_type;

-- Транзакция по банковской карте: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.trans;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.trans (
    ctl_loading BIGINT,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    self_service_device_num_self_service_device_dp_code STRING,
    self_service_device_num_self_service_device_sk BIGINT,
    trans_acqrng_authoriz_status_num STRING,
    trans_acqrng_authoriz_typ_num STRING,
    trans_acqrng_bank_card_valid_num STRING,
    trans_acqrng_cardholder_latin_name STRING,
    trans_acqrng_country_digital_code STRING,
    trans_acqrng_instit_equil_num STRING,
    trans_acqrng_network_issuer_instit_num STRING,
    trans_acqrng_rf_flag BOOLEAN,
    trans_acqrng_sbercard_flag BOOLEAN,
    trans_authoriz_dttm TIMESTAMP,
    trans_authoriz_with_round_amt DECIMAL(38,10),
    trans_bank_card_num STRING,
    trans_cancel_flag BOOLEAN,
    trans_city_name STRING,
    trans_contr_name STRING,
    trans_crncy_dp_code STRING,
    trans_crncy_sk BIGINT,
    trans_dp_code STRING,
    trans_intern_resp_num STRING,
    trans_pay_sys_code STRING,
    trans_rrn_num STRING,
    trans_sid STRING,
    type_code STRING
)
partitioned by (p1month STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/snp/trans';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_snp.trans;


------------------------------------------------------------------------------------------------------------------------
-- Published difference data
------------------------------------------------------------------------------------------------------------------------

-- Адрес: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.addr;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.addr (
    addr_dp_code STRING,
    addr_oktmo2_dp_code STRING,
    addr_oktmo2_sk BIGINT,
    addr_sk BIGINT,
    city_name STRING,
    cntry_dp_code STRING,
    cntry_sk BIGINT,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    district_name STRING,
    fias_city_type_dp_code STRING,
    fias_city_type_sk BIGINT,
    fias_code STRING,
    fias_district_type_dp_code STRING,
    fias_district_type_sk BIGINT,
    fias_locty_type_dp_code STRING,
    fias_locty_type_sk BIGINT,
    fias_rgn_type_dp_code STRING,
    fias_rgn_type_sk BIGINT,
    fias_street_type_dp_code STRING,
    fias_street_type_sk BIGINT,
    idx_num STRING,
    kladr_code STRING,
    locty_name STRING,
    okato2_dp_code STRING,
    okato2_sk BIGINT,
    reg_addr_name STRING,
    rus_fed_subj_dp_code STRING,
    rus_fed_subj_sk BIGINT,
    sid STRING,
    src_txt STRING,
    street_name STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/addr';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.addr;

-- Здание/сооружение в адресе: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.addr_building;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.addr_building (
    addr_building_dp_code STRING,
    addr_building_num STRING,
    addr_building_sk BIGINT,
    addr_dp_code STRING,
    addr_sk BIGINT,
    as_house_types_dp_code STRING,
    as_house_types_sk BIGINT,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/addr_building';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.addr_building;

-- Местоположение по адресу: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.addr_place;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.addr_place (
    addr_place_access_for_disable_flag BOOLEAN,
    addr_place_addr_dp_code STRING,
    addr_place_addr_sk BIGINT,
    addr_place_div_flag BOOLEAN,
    addr_place_dp_code STRING,
    addr_place_name STRING,
    addr_place_public_flag BOOLEAN,
    addr_place_sk BIGINT,
    addr_place_stock_flag BOOLEAN,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/addr_place';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.addr_place;

-- Помещение в пределах здания/сооружения в адресе: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.addr_placement;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.addr_placement (
    addr_dp_code STRING,
    addr_placement_dp_code STRING,
    addr_placement_num STRING,
    addr_placement_sk BIGINT,
    addr_sk BIGINT,
    as_apartment_types_dp_code STRING,
    as_apartment_types_sk BIGINT,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/addr_placement';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.addr_placement;

-- Тип адресных объектов уровня Помещение ГАР (ФИАС): hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.as_apartment_types;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.as_apartment_types (
    as_apartment_types_code STRING,
    as_apartment_types_dp_code STRING,
    as_apartment_types_sk BIGINT,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/as_apartment_types';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.as_apartment_types;

-- Тип адресных объектов уровня Помещение ГАР (ФИАС): satellite table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.as_apartment_types_h;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.as_apartment_types_h (
    as_apartment_types_desc_txt STRING,
    as_apartment_types_dp_code STRING,
    as_apartment_types_sk BIGINT,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    end_dt DATE,
    p1month STRING,
    start_dt DATE
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/as_apartment_types_h';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.as_apartment_types_h;

-- Тип адресных объектов уровня Здание (сооружение) ГАР (ФИАС): hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.as_house_types;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.as_house_types (
    as_house_types_code STRING,
    as_house_types_dp_code STRING,
    as_house_types_sk BIGINT,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/as_house_types';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.as_house_types;

-- Тип адресных объектов уровня Здание (сооружение) ГАР (ФИАС): satellite table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.as_house_types_h;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.as_house_types_h (
    as_house_types_desc_txt STRING,
    as_house_types_dp_code STRING,
    as_house_types_sk BIGINT,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    end_dt DATE,
    p1month STRING,
    start_dt DATE
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/as_house_types_h';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.as_house_types_h;

-- Страна мира ОКСМ: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.cntry;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.cntry (
    cntry_dp_code STRING,
    cntry_sk BIGINT,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    digital_code STRING,
    dirty_flag BOOLEAN,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/cntry';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.cntry;

-- Валюта или учетный металл: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.crncy;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.crncy (
    crncy_dp_code STRING,
    crncy_sk BIGINT,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    digital_code STRING,
    dirty_flag BOOLEAN,
    sid STRING,
    type_code STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/crncy';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.crncy;

-- Подразделение территориальной структуры Сбербанка: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.div_;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.div_ (
    code STRING,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    div_dp_code STRING,
    div_sk BIGINT,
    legal_addr_dp_code STRING,
    legal_addr_sk BIGINT,
    parent_div_dp_code STRING,
    parent_div_sk BIGINT,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/div_';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.div_;

-- Подразделение территориальной структуры Сбербанка: satellite table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.div_h;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.div_h (
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    div_dp_code STRING,
    div_name STRING,
    div_sk BIGINT,
    end_dt DATE,
    fact_addr_dp_code STRING,
    fact_addr_sk BIGINT,
    p1month STRING,
    start_dt DATE
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/div_h';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.div_h;

-- Тип города по ФИАС: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.fias_city_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.fias_city_type (
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    fias_city_type_code STRING,
    fias_city_type_dp_code STRING,
    fias_city_type_name STRING,
    fias_city_type_sk BIGINT,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/fias_city_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.fias_city_type;

-- Тип района по ФИАС: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.fias_district_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.fias_district_type (
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    fias_district_type_code STRING,
    fias_district_type_dp_code STRING,
    fias_district_type_name STRING,
    fias_district_type_sk BIGINT,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/fias_district_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.fias_district_type;

-- Тип населённого пункта по ФИАС: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.fias_locty_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.fias_locty_type (
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    fias_locty_type_code STRING,
    fias_locty_type_dp_code STRING,
    fias_locty_type_name STRING,
    fias_locty_type_sk BIGINT,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/fias_locty_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.fias_locty_type;

-- Тип региона по ФИАС: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.fias_rgn_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.fias_rgn_type (
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    fias_rgn_type_code STRING,
    fias_rgn_type_dp_code STRING,
    fias_rgn_type_name STRING,
    fias_rgn_type_sk BIGINT,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/fias_rgn_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.fias_rgn_type;

-- Тип улицы по ФИАС: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.fias_street_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.fias_street_type (
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    fias_street_type_code STRING,
    fias_street_type_dp_code STRING,
    fias_street_type_name STRING,
    fias_street_type_sk BIGINT,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/fias_street_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.fias_street_type;

-- Географическая точка: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.geo_point;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.geo_point (
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    geo_point_dp_code STRING,
    geo_point_sk BIGINT,
    latitude_val STRING,
    longitude_val STRING,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/geo_point';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.geo_point;

-- Географическая точка адреса: link table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.geo_point_addr;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.geo_point_addr (
    addr_dp_code STRING,
    addr_sk BIGINT,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    end_dt DATE,
    deleted_flag BOOLEAN,
    geo_point_addr_dp_code STRING,
    geo_point_addr_sk BIGINT,
    geo_point_dp_code STRING,
    geo_point_sk BIGINT,
    p1month STRING,
    sid STRING,
    start_dt DATE
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/geo_point_addr';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.geo_point_addr;

-- Объект административно-территориального деления ОКАТО: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.okato2;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.okato2 (
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    okato2_dp_code STRING,
    okato2_full_code STRING,
    okato2_sk BIGINT,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/okato2';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.okato2;

-- Муниципальный административно-территориальный объект ОКТМО: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.oktmo2;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.oktmo2 (
    code STRING,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    oktmo2_dp_code STRING,
    oktmo2_sk BIGINT,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/oktmo2';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.oktmo2;

-- Субъект Российской Федерации: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.rus_fed_subj;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.rus_fed_subj (
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    rus_fed_subj_code STRING,
    rus_fed_subj_dp_code STRING,
    rus_fed_subj_sk BIGINT,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/rus_fed_subj';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.rus_fed_subj;

-- Устройство самообслуживания: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device (
    cashless_pay_flag BOOLEAN,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    mcc_code STRING,
    merchant_num STRING,
    reg_dttm TIMESTAMP,
    self_service_device_dp_code STRING,
    self_service_device_iinventory_num STRING,
    self_service_device_num STRING,
    self_service_device_serial_num STRING,
    self_service_device_sk BIGINT,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/self_service_device';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device;

-- Состояние устройств самообслуживания: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_condition;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_condition (
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    self_service_device_condition_code STRING,
    self_service_device_condition_desc_txt STRING,
    self_service_device_condition_dp_code STRING,
    self_service_device_condition_name STRING,
    self_service_device_condition_sk BIGINT,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/self_service_device_condition';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_condition;

-- Наличная валюта устройства самообслуживания: link table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_currency;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_currency (
    crncy_dp_code STRING,
    crncy_sk BIGINT,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    end_dt DATE,
    deleted_flag BOOLEAN,
    p1month STRING,
    self_service_device_currency_dp_code STRING,
    self_service_device_currency_sk BIGINT,
    self_service_device_dp_code STRING,
    self_service_device_sk BIGINT,
    sid STRING,
    start_dt DATE
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/self_service_device_currency';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_currency;

-- Устройство самообслуживания: satellite table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_h;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_h (
    audio_out_flag BOOLEAN,
    barcode_reader_flag BOOLEAN,
    block_flag BOOLEAN,
    cash_accept_module_active_flag BOOLEAN,
    condition_self_service_device_condition_dp_code STRING,
    condition_self_service_device_condition_sk BIGINT,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    div_owner_id_div_dp_code STRING,
    div_owner_id_div_sk BIGINT,
    div_place_id_div_dp_code STRING,
    div_place_id_div_sk BIGINT,
    end_dt DATE,
    model_self_service_device_model_dp_code STRING,
    model_self_service_device_model_sk BIGINT,
    network_addr_val STRING,
    nfc_flag BOOLEAN,
    owner_name STRING,
    p1month STRING,
    self_collection_flag BOOLEAN,
    self_service_device_addr_place_dp_code STRING,
    self_service_device_addr_place_sk BIGINT,
    self_service_device_button_screen_flag BOOLEAN,
    self_service_device_dp_code STRING,
    self_service_device_place_access_interval_schedule_client_txt STRING,
    self_service_device_place_access_interval_schedule_flm_txt STRING,
    self_service_device_place_access_interval_schedule_inkas_txt STRING,
    self_service_device_place_access_interval_schedule_slm_txt STRING,
    self_service_device_portable_flag BOOLEAN,
    self_service_device_sk BIGINT,
    self_service_device_touch_screen_flag BOOLEAN,
    software_version_txt STRING,
    start_dt DATE,
    status_self_service_device_status_dp_code STRING,
    status_self_service_device_status_sk BIGINT
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/self_service_device_h';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_h;

-- Модификация устройств самообслуживания: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_model;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_model (
    cashin_flag BOOLEAN,
    cashout_flag BOOLEAN,
    cashrecycling_flag BOOLEAN,
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    manufacturer_name STRING,
    model_name STRING,
    self_service_device_model_dp_code STRING,
    self_service_device_model_sk BIGINT,
    sid STRING,
    type_self_service_device_type_dp_code STRING,
    type_self_service_device_type_sk BIGINT
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/self_service_device_model';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_model;

-- Статус устройств самообслуживания: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_status;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_status (
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    self_service_device_status_code STRING,
    self_service_device_status_desc_txt STRING,
    self_service_device_status_dp_code STRING,
    self_service_device_status_name STRING,
    self_service_device_status_sk BIGINT,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/self_service_device_status';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_status;

-- Тип устройств самообслуживания: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_type (
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    self_service_device_type_code STRING,
    self_service_device_type_dp_code STRING,
    self_service_device_type_name STRING,
    self_service_device_type_sk BIGINT,
    sid STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/self_service_device_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.self_service_device_type;

-- Транзакция по банковской карте: hub table

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.trans;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.trans (
    ctl_action STRING,
    ctl_validfrom TIMESTAMP,
    deleted_flag BOOLEAN,
    dirty_flag BOOLEAN,
    p1month STRING,
    self_service_device_num_self_service_device_dp_code STRING,
    self_service_device_num_self_service_device_sk BIGINT,
    trans_acqrng_authoriz_status_num STRING,
    trans_acqrng_authoriz_typ_num STRING,
    trans_acqrng_bank_card_valid_num STRING,
    trans_acqrng_cardholder_latin_name STRING,
    trans_acqrng_country_digital_code STRING,
    trans_acqrng_instit_equil_num STRING,
    trans_acqrng_network_issuer_instit_num STRING,
    trans_acqrng_rf_flag BOOLEAN,
    trans_acqrng_sbercard_flag BOOLEAN,
    trans_authoriz_dttm TIMESTAMP,
    trans_authoriz_with_round_amt DECIMAL(38,10),
    trans_bank_card_num STRING,
    trans_cancel_flag BOOLEAN,
    trans_city_name STRING,
    trans_contr_name STRING,
    trans_crncy_dp_code STRING,
    trans_crncy_sk BIGINT,
    trans_dp_code STRING,
    trans_intern_resp_num STRING,
    trans_pay_sys_code STRING,
    trans_rrn_num STRING,
    trans_sid STRING,
    type_code STRING
)
partitioned by (ctl_loading BIGINT,ctl_do STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/diff/trans';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_diff.trans;


------------------------------------------------------------------------------------------------------------------------
-- CTL_LOG and SUCCESS_LOG tables
------------------------------------------------------------------------------------------------------------------------

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.ctl_log;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.ctl_log(
        provider_product_code STRING,
        provider_dataset_code STRING,
        consumer_product_code STRING,
        consumer_dataset_code STRING,
        provider_loading_id   INTEGER,
        consumer_loading_id   INTEGER,
        upd_provider_loading_id INTEGER,
        upd_consumer_loading_id INTEGER,
        consumer_loading_dttm TIMESTAMP,
        version STRING)
        partitioned by (registry_month STRING)
    ROW FORMAT DELIMITED
    FIELDS TERMINATED BY ','
    STORED AS TEXTFILE
    location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/ctl_log'
    tblproperties ("skip.header.line.count"="1");

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.ctl_log;


drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.success_log;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.success_log(
        program_unit STRING,
        upd_loading_id INTEGER)

    ROW FORMAT DELIMITED
    FIELDS TERMINATED BY ','
    STORED AS TEXTFILE
    location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/success_log'
    tblproperties ("skip.header.line.count"="1");

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.success_log;