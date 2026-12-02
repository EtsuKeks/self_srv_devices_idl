-------------- chg_addr -------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_addr;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_addr (
    addr_src_txt STRING,
	addr_idx_num STRING,
	sid STRING,
	rus_fed_subj_sid_gold STRING,
	rus_fed_subj_code STRING,
	rus_fed_subj_sid STRING,
	fias_rgn_type_sid STRING,
	reg_addr_name STRING,
	district_name STRING,
	fias_district_type_sid STRING,
	city_name STRING,
	fias_city_type_sid STRING,
	locty_name STRING,
	fias_locty_type_sid STRING,
	street_name STRING,
	fias_street_type_sid STRING,
	kladr_code STRING,
	fias_code STRING,
	okato2_sid_gold STRING,
	okato2_sid STRING,
	okato2_code STRING,
	addr_sid STRING,
	oktmo2_sid_gold STRING,
	oktmo2_sid STRING,
	oktmo2_code STRING,
	cntry_sid_gold STRING,
	cntry_digital_code STRING,
	cntry_sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_addr';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_addr;



-------------- chg_fias_city_type -----------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_fias_city_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_fias_city_type (
	fias_city_type_code STRING,
	fias_city_type_name STRING,
	fias_city_type_sid STRING
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_fias_city_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_fias_city_type;



------------- chg_fias_district_type ----------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_fias_district_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_fias_district_type (
	fias_district_type_code STRING,
	fias_district_type_name STRING,
	fias_district_type_sid STRING

)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_fias_district_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_fias_district_type;


------------- chg_fias_locty_type ------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_fias_locty_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_fias_locty_type (
	fias_locty_type_code STRING,
	fias_locty_type_name STRING,
	fias_locty_type_sid STRING

)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_fias_locty_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_fias_locty_type;



-------------- chg_fias_rgn_type ---------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_fias_rgn_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_fias_rgn_type (
	fias_rgn_type_code STRING,
	fias_rgn_type_name STRING,
	fias_rgn_type_sid STRING

)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_fias_rgn_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_fias_rgn_type;



-------------- chg_fias_street_type -----------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_fias_street_type;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_fias_street_type (
	fias_street_type_code STRING,
	fias_street_type_name STRING,
	fias_street_type_sid STRING

)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_fias_street_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_fias_street_type;



-------------- chg_okato2 ---------------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_okato2;

CREATE external TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_okato2(
	okato2_code string,
	okato2_sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_okato2';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_okato2;



-------------- chg_oktmo2 ---------------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_oktmo2;

CREATE external TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_oktmo2(
	oktmo2_code string,
	oktmo2_sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_oktmo2';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_oktmo2;



-------------- chg_rus_fed_subj ---------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_rus_fed_subj;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_rus_fed_subj(
	rus_fed_subj_code string,
	rus_fed_subj_sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_rus_fed_subj';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_rus_fed_subj;



-------------- chg_cntry ----------------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_cntry;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_cntry(
	cntry_digital_code string,
	cntry_sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_cntry';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_cntry;



-------------- chg_addr_place -----------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_addr_place;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_addr_place(
	addr_sid string,
	addr_place_access_for_disable_flag boolean,
	addr_place_name string,
	addr_place_stock_flag boolean,
	addr_place_div_flag boolean,
	addr_place_public_flag boolean,
	addr_place_sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_addr_place';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_addr_place;



-------------- chg_div_ ----------------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_div_;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_div_(
	div_code string,
	div_sid string,
	vspc_sid string,
  	vspc_div_sk BIGINT,
	legal_addr_sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_div_';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_div_;



-------------- chg_div_h ----------------------------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_div_h;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_div_h(
	div_name string,
	fact_addr_sid string,
	div_sid string,
    vspc_sid string,
    vspc_div_sk BIGINT
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_div_h';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_div_h;



-------------- chg_geo_point ------------------------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_geo_point;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_geo_point(
	latitude_val string,
	longitude_val string,
	sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_geo_point';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_geo_point;



-------------- chg_geo_point_addr -------------------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_geo_point_addr;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_geo_point_addr(
	geo_point_sid string,
	addr_sid string,
	geo_point_addr_sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_geo_point_addr';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_geo_point_addr;



-------------- chg_self_service_device --------------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device(
	self_service_device_num string,
	self_service_device_iinventory_num string,
	self_service_device_serial_num string,
	mcc_code string,
	merchant_num string,
	cashless_pay_flag boolean,
	reg_dttm timestamp,
	sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_self_service_device';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device;




-------------- chg_self_service_device_condition ----------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_condition;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_condition(
	self_service_device_condition_code string,
	self_service_device_condition_name string,
	self_service_device_condition_desc_txt string,
	sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_self_service_device_condition';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_condition;


-------------- chg_self_service_device_currency -----------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_currency;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_currency(
	crncy_gold_sid string,
	crncy_gold_sk bigint,
	crncy_sid string,
	self_service_device_currency_sid string,
	self_service_device_sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_self_service_device_currency';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_currency;


-------------- chg_self_service_device_h ------------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_h;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_h(
	network_addr_val string,
	software_version_txt string,
	block_flag boolean,
	barcode_reader_flag boolean,
	audio_out_flag boolean,
	end_dt DATE,
	start_dt DATE,
	nfc_flag boolean,
	owner_name string,
	self_service_device_status_sid string,
	self_service_device_condition_sid string,
	self_service_device_model_sid string,
	self_service_device_place_access_interval_schedule_client_txt string,
	self_service_device_place_access_interval_schedule_inkas_txt string,
	self_service_device_place_access_interval_schedule_flm_txt string,
	self_service_device_place_access_interval_schedule_slm_txt string,
	self_collection_flag boolean,
	self_service_device_button_screen_flag boolean,
	cash_accept_module_active_flag boolean,
	self_service_device_portable_flag boolean,
	self_service_device_touch_screen_flag boolean,
	div_owner_sid string,
	div_place_sid string,
	self_service_device_sid string,
	addr_place_sid string,
	ctl_validfrom TIMESTAMP,
	vspc_owner_sid string,
    vspc_owner_div_sk bigint,
    vspc_place_sid string,
    vspc_place_div_sk bigint
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_self_service_device_h';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_h;




-------------- chg_self_service_device_model --------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_model;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_model(
	manufacturer_name string,
	model_name string,
	cashin_flag boolean,
	cashrecycling_flag boolean,
	self_service_device_type_sid string,
	self_service_device_model_sid string,
	cashout_flag boolean
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_self_service_device_model';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_model;



-------------- chg_self_service_device_status -------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_status;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_status(
	self_service_device_status_code string,
	self_service_device_status_name string,
	self_service_device_status_desc_txt string,
	sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_self_service_device_status';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_status;


-------------- chg_self_service_device_type -----------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_type;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_type(
	self_service_device_type_code string,
	self_service_device_type_name string,
	sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_self_service_device_type';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_type;




------------ chg_as_house_types_gold ------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_as_house_types_gold;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_as_house_types_gold(
	sid string,
	as_house_types_sk bigint,
	sid_gold string, 
	as_house_types_desc_txt_gold string,
	as_house_types_desc_txt string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_as_house_types_gold';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_as_house_types_gold;



------------ chg_as_apartment_types ---------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_as_apartment_types_gold;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_as_apartment_types_gold(
	sid string,
	as_apartment_types_sk bigint,
	sid_gold string,
	as_apartment_types_desc_txt_gold string,
	as_apartment_types_desc_txt string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_as_apartment_types_gold';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_as_apartment_types_gold;



-------------- chg_type_mapping ------------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_type_mapping;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_type_mapping(
  key_ string,
  value_ string
)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_type_mapping';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_type_mapping;




-------------- chg_addr_placement -------------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_addr_placement;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_addr_placement(
	as_apartment_types_sid string,
	as_apartment_types_sid_gold string,
	addr_placement_sid string,
	addr_sid string,
	addr_placement_num string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_addr_placement';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_addr_placement;




-------------- chg_addr_building ---------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_addr_building;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_addr_building(
	as_house_types_sid string,
	as_house_types_sid_gold string,
	addr_sid string,
	addr_building_sid string,
	addr_building_num string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_addr_building';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_addr_building;



-------------- chg_crncy ----------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_crncy;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_crncy(
	crncy_dp_code string,
	crncy_sk bigint,
	digital_code string,
	sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_crncy';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_crncy;




---------------- chg_self_service_device_tps --------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_tps;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_tps(
	sid string,
	self_service_device_sk string,
	self_service_device_num string,
	self_service_device_dp_code string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_self_service_device_tps';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_tps;



------------ chg_tps ----------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_tps;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_tps(
	self_service_device_sid string,
	self_service_device_num string,
	trans_bank_card_num string,
	trans_acqrng_network_issuer_instit_num string,
	trans_acqrng_country_digital_code string,
	trans_acqrng_cardholder_latin_name string,
	trans_acqrng_bank_card_valid_num string,
	trans_acqrng_authoriz_status_num string,
	trans_acqrng_authoriz_typ_num string,
	trans_acqrng_instit_equil_num string,
	trans_acqrng_sbercard_flag boolean,
	trans_acqrng_rf_flag boolean,
	trans_authoriz_dttm timestamp,
	trans_authoriz_with_round_amt decimal(38,10),
	trans_rrn_num string,
	trans_contr_name string,
	trans_city_name string,
	trans_intern_resp_num string,
	trans_cancel_flag boolean,
	trans_pay_sys_code string,
	trans_sid string,
	trans_self_service_device_num_self_service_device_dp_code string,
	trans_dp_code string,
	trans_crncy_dp_code string,
	type_code string,
	crncy_digital_code string,
	crncy_sid string,
	crncy_gold_crncy_sk bigint,
	crncy_gold_sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_tps';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_tps;




-------------- chg_crncy_dirty ---------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_crncy_dirty;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_crncy_dirty(
	crncy_digital_code string,
	crncy_sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_crncy_dirty';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_crncy_dirty;



------- chg_self_service_device_full -------------------
drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_full;

CREATE EXTERNAL TABLE usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_full(
	self_service_device_num string,
	self_service_device_iinventory_num string,
	self_service_device_serial_num string,
	mcc_code string,
	merchant_num string,
	cashless_pay_flag boolean,
	reg_dttm timestamp,
	sid string
)

stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/chg_self_service_device_full';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.chg_self_service_device_full;

------------------------------------------------------------------------------------------------------------------------
-- entity_statistic table
------------------------------------------------------------------------------------------------------------------------

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.entity_statistic;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.entity_statistic (
    src_table STRING,
    ctl_loading BIGINT,
    loading_date TIMESTAMP
)
partitioned by (dst_table STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/entity_statistic';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.entity_statistic;

------------------------------------------------------------------------------------------------------------------------
-- partitions_statistic table
------------------------------------------------------------------------------------------------------------------------

drop table if exists usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.partitions_statistic;

create external table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.partitions_statistic (
    partition_value STRING,
    ctl_loading BIGINT,
    loading_date TIMESTAMP
)
partitioned by (dst_table STRING)
stored as parquet
location '/data/usl/{{ logical_env_prefix_with_slash }}self_srv_devices_idl/stg/partitions_statistic';

msck repair table usl_{{ logical_env_prefix }}self_srv_devices_idl_stg.partitions_statistic;
