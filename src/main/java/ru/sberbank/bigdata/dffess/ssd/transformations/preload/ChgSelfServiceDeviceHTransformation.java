package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICEH;
import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_SELFSERVICEDEVICETPS;

public class ChgSelfServiceDeviceHTransformation extends BaseTransformation {

    public static final String CODE = CHG_SELFSERVICEDEVICEH;

    public ChgSelfServiceDeviceHTransformation(App app) {
        super(app, CODE);
    }

    @Override
    public void run() {
        SparkSession spark = SparkSession.active();
        Dataset<Row> preselect = spark.sql(getPreselectSQL(app.ctx().getLoadMode())).distinct();
        PreloadSupport.writeStgTable(STG_SCHEMA, CODE, preselect);
    }

    public static String getPreselectSQL(App.LoadMode loadMode) {
        String condition = loadMode == App.LoadMode.INITIAL
            ? ""
            : "WHERE current_date() between start_dt and end_dt ";

        return " select  " +
            "         coalesce(t_main.network_addr_val, t_add.network_addr_val ) as network_addr_val, " +
            "         coalesce(t_main.software_version_txt, t_add.software_version_txt ) as software_version_txt, " +
            "         coalesce(t_main.block_flag, t_add.block_flag ) as block_flag, " +
            "         coalesce(t_main.barcode_reader_flag, t_add.barcode_reader_flag ) as barcode_reader_flag, " +
            "         coalesce(t_main.audio_out_flag, t_add.audio_out_flag ) as audio_out_flag, " +
            "         coalesce(t_main.nfc_flag, t_add.nfc_flag ) as nfc_flag, " +
            "         coalesce(t_main.owner_name, t_add.owner_name ) as owner_name, " +
            "         coalesce(t_main.self_service_device_status_sid, t_add.self_service_device_status_sid ) as self_service_device_status_sid, " +
            "         coalesce(t_main.self_service_device_condition_sid, t_add.self_service_device_condition_sid ) as self_service_device_condition_sid, " +
            "         coalesce(t_main.self_service_device_model_sid, t_add.self_service_device_model_sid ) as self_service_device_model_sid, " +
            "         coalesce(t_main.self_service_device_place_access_interval_schedule_client_txt, t_add.self_service_device_place_access_interval_schedule_client_txt ) as self_service_device_place_access_interval_schedule_client_txt, " +
            "         coalesce(t_main.self_service_device_place_access_interval_schedule_inkas_txt, t_add.self_service_device_place_access_interval_schedule_inkas_txt ) as self_service_device_place_access_interval_schedule_inkas_txt, " +
            "         coalesce(t_main.self_service_device_place_access_interval_schedule_flm_txt, t_add.self_service_device_place_access_interval_schedule_flm_txt ) as self_service_device_place_access_interval_schedule_flm_txt, " +
            "         coalesce(t_main.self_service_device_place_access_interval_schedule_slm_txt, t_add.self_service_device_place_access_interval_schedule_slm_txt ) as self_service_device_place_access_interval_schedule_slm_txt, " +
            "         coalesce(t_main.self_collection_flag, t_add.self_collection_flag ) as self_collection_flag, " +
            "         coalesce(t_main.self_service_device_button_screen_flag, t_add.self_service_device_button_screen_flag ) as self_service_device_button_screen_flag, " +
            "         coalesce(t_main.cash_accept_module_active_flag, t_add.cash_accept_module_active_flag ) as cash_accept_module_active_flag, " +
            "         coalesce(t_main.self_service_device_portable_flag, t_add.self_service_device_portable_flag ) as self_service_device_portable_flag, " +
            "         coalesce(t_main.self_service_device_touch_screen_flag, t_add.self_service_device_touch_screen_flag ) as self_service_device_touch_screen_flag, " +
            "         coalesce(t_main.div_owner_sid, t_add.div_owner_sid ) as div_owner_sid, " +
            "         coalesce(t_main.div_place_sid, t_add.div_place_sid ) as div_place_sid, " +
            "         coalesce(t_main.self_service_device_sid, t_add.self_service_device_sid ) as self_service_device_sid, " +
            "         coalesce(t_main.addr_place_sid, t_add.addr_place_sid ) as addr_place_sid, " +
            "         coalesce(t_main.vspc_owner_sid, t_add.vspc_owner_sid ) as vspc_owner_sid, " +
            "         coalesce(t_main.vspc_owner_div_sk, t_add.vspc_owner_div_sk ) as vspc_owner_div_sk, " +
            "         coalesce(t_main.vspc_place_sid, t_add.vspc_place_sid ) as vspc_place_sid, " +
            "         coalesce(t_main.vspc_place_div_sk, t_add.vspc_place_div_sk ) as vspc_place_div_sk, " +
            "         cast(coalesce(t_main.start_dt, '1900-01-01' ) as date) as start_dt, " +
            "         cast(coalesce(t_main.end_dt, '9999-12-31' ) as date) as end_dt, " +
            "         cast(null as timestamp) as ctl_validfrom " +
            " from ( " +
            "         select       " +
            "              self_service_device_h.network_addr_val,      " +
            "              self_service_device_h.software_version_txt,      " +
            "              self_service_device_h.block_flag,      " +
            "              self_service_device_h.barcode_reader_flag,      " +
            "              self_service_device_h.audio_out_flag,      " +
            "              self_service_device_h.nfc_flag,      " +
            "              self_service_device_h.owner_name,      " +
            "              self_service_device_status.sid as self_service_device_status_sid,      " +
            "              self_service_device_condition.sid as self_service_device_condition_sid,      " +
            "              self_service_device_model.sid as self_service_device_model_sid,      " +
            "              self_service_device_h.self_service_device_place_access_interval_schedule_client_txt,      " +
            "              self_service_device_h.self_service_device_place_access_interval_schedule_inkas_txt,      " +
            "              self_service_device_h.self_service_device_place_access_interval_schedule_flm_txt,      " +
            "              self_service_device_h.self_service_device_place_access_interval_schedule_slm_txt,      " +
            "              self_service_device_h.self_collection_flag,      " +
            "              self_service_device_h.self_service_device_button_screen_flag,      " +
            "              self_service_device_h.cash_accept_module_active_flag,      " +
            "              self_service_device_h.self_service_device_portable_flag,      " +
            "              self_service_device_h.self_service_device_touch_screen_flag,      " +
            "              div_owner.sid as div_owner_sid,      " +
            "              div_place.sid as div_place_sid,      " +
            "              self_service_device.sid as self_service_device_sid,      " +
            "              addr_place.sid as addr_place_sid,      " +
            "              vspc_owner.sid as vspc_owner_sid,      " +
            "              vspc_owner.div_sk as vspc_owner_div_sk,      " +
            "              vspc_place.sid as vspc_place_sid,      " +
            "              vspc_place.div_sk as vspc_place_div_sk,      " +
            "              self_service_device_h.start_dt,      " +
            "              self_service_device_h.end_dt      " +
            "          from       " +
            "              ( select * from     " +
            "                 usl_self_srv_devices_ndl_parus_snp.self_service_device as self_service_device      " +
            "                WHERE NOT COALESCE(deleted_flag, FALSE)      " +
            "               ) as self_service_device     " +
            "          left join (      " +
            "              select       " +
            "                  *      " +
            "              from       " +
            "                  usl_self_srv_devices_ndl_parus_snp.self_service_device_h " + condition +
            "          ) as self_service_device_h      " +
            "          ON      " +
            "              self_service_device_h.self_service_device_sk = self_service_device.self_service_device_sk      " +
            "          left join (      " +
            "              select       " +
            "                  *      " +
            "              from       " +
            "                  usl_self_srv_devices_ndl_parus_snp.addr_place  WHERE NOT COALESCE(deleted_flag, FALSE)     " +
            "          ) addr_place      " +
            "          ON      " +
            "              self_service_device_h.self_service_device_addr_place_sk = addr_place.addr_place_sk      " +
            "          left join (      " +
            "              select       " +
            "                  *      " +
            "              from       " +
            "                  usl_self_srv_devices_ndl_parus_snp.div_  WHERE NOT COALESCE(deleted_flag, FALSE)     " +
            "          ) div_owner      " +
            "          ON      " +
            "              self_service_device_h.div_owner_id_div_sk = div_owner.div_sk      " +
            "          left join (      " +
            "            select distinct      " +
            "              tb_code,      " +
            "              osb_code,      " +
            "              vsp_code,      " +
            "              div_sk,      " +
            "              sid,      " +
            "              rn       " +
            "            from (      " +
            "              select       " +
            "                substr('0000000000' || tb_code, -10) as tb_code,      " +
            "                substr('0000000000' || osb_code, -10) as osb_code,      " +
            "                substr('0000000000' || vsp_code, -10) as vsp_code,      " +
            "                div_sk,      " +
            "                sid,      " +
            "                row_number() over (      " +
            "                  partition by       " +
            "                    substr('0000000000' || tb_code, -10),      " +
            "                    substr('0000000000' || osb_code, -10),      " +
            "                    substr('0000000000' || vsp_code, -10)      " +
            "                  order by       " +
            "                    div_open_dt desc      " +
            "                ) as rn      " +
            "              from (      " +
            "                select      " +
            "                  tb_code,      " +
            "                  case       " +
            "                    when length(subbranch_code) <= 3 then ''      " +
            "                    when osb_code = '' then vsp_code       " +
            "                    else osb_code       " +
            "                  end as osb_code,      " +
            "                  case       " +
            "                    when osb_code = '' then ''       " +
            "                    else vsp_code       " +
            "                  end as vsp_code,      " +
            "                  div_sk,      " +
            "                  sid,      " +
            "                  div_open_dt      " +
            "                from (      " +
            "                  SELECT       " +
            "                    subbranch_code,      " +
            "                    substr(subbranch_code, 0, 3) as tb_code,      " +
            "                    case       " +
            "                      when cast(substr(substr(subbranch_code, 4), 0, length(substr(subbranch_code, 4))-length(short_div_code)) as int) = 0 then substr(subbranch_code, 4)      " +
            "                      else substr(substr(subbranch_code, 4), 0, length(substr(subbranch_code, 4))-length(short_div_code))      " +
            "                    end as osb_code,      " +
            "                    case       " +
            "                      when cast(substr(substr(subbranch_code, 4), 0, length(substr(subbranch_code, 4))-length(short_div_code)) as int) = 0 then ''      " +
            "                      else short_div_code      " +
            "                    end as vsp_code,      " +
            "                    div_sk,      " +
            "                    sid,      " +
            "                    div_open_dt      " +
            "                  FROM       " +
            "                    usl_vspc_idl_snp.div_      " +
            "                  where      " +
            "                    NOT COALESCE(deleted_flag, FALSE)      " +
            "                          " +
            "                ) vspc       " +
            "              ) vspc      " +
            "            ) vspc      " +
            "            where      " +
            "              rn = 1      " +
            "          ) vspc_owner      " +
            "            on coalesce(substr('0000000000' || coalesce(nullif(split(div_owner.sid, '\\\\|')[0], 'NULL'), ''), -10), 'null') = coalesce(vspc_owner.tb_code, 'null')      " +
            "            and coalesce(substr('0000000000' || coalesce(nullif(split(div_owner.sid, '\\\\|')[1], 'NULL'), ''), -10), 'null') = coalesce(vspc_owner.osb_code, 'null')      " +
            "            and coalesce(substr('0000000000' || coalesce(nullif(split(div_owner.sid, '\\\\|')[2], 'NULL'), ''), -10), 'null') = coalesce(vspc_owner.vsp_code, 'null')      " +
            "          left join (      " +
            "              select       " +
            "                  *      " +
            "              from       " +
            "                  usl_self_srv_devices_ndl_parus_snp.div_  WHERE NOT COALESCE(deleted_flag, FALSE)     " +
            "          ) div_place      " +
            "          ON      " +
            "              self_service_device_h.div_place_id_div_sk = div_place.div_sk      " +
            "          left join (      " +
            "            select distinct      " +
            "              tb_code,      " +
            "              osb_code,      " +
            "              vsp_code,      " +
            "              div_sk,      " +
            "              sid,      " +
            "              rn       " +
            "            from (      " +
            "              select       " +
            "                substr('0000000000' || tb_code, -10) as tb_code,      " +
            "                substr('0000000000' || osb_code, -10) as osb_code,      " +
            "                substr('0000000000' || vsp_code, -10) as vsp_code,      " +
            "                div_sk,      " +
            "                sid,      " +
            "                row_number() over (      " +
            "                  partition by       " +
            "                    substr('0000000000' || tb_code, -10),      " +
            "                    substr('0000000000' || osb_code, -10),      " +
            "                    substr('0000000000' || vsp_code, -10)      " +
            "                  order by       " +
            "                    div_open_dt desc      " +
            "                ) as rn      " +
            "              from (      " +
            "                select      " +
            "                  tb_code,      " +
            "                  case       " +
            "                    when length(subbranch_code) <= 3 then ''      " +
            "                    when osb_code = '' then vsp_code       " +
            "                    else osb_code       " +
            "                  end as osb_code,      " +
            "                  case       " +
            "                    when osb_code = '' then ''       " +
            "                    else vsp_code       " +
            "                  end as vsp_code,      " +
            "                  div_sk,      " +
            "                  sid,      " +
            "                  div_open_dt      " +
            "                from (      " +
            "                  SELECT       " +
            "                    subbranch_code,      " +
            "                    substr(subbranch_code, 0, 3) as tb_code,      " +
            "                    case       " +
            "                      when cast(substr(substr(subbranch_code, 4), 0, length(substr(subbranch_code, 4))-length(short_div_code)) as int) = 0 then substr(subbranch_code, 4)      " +
            "                      else substr(substr(subbranch_code, 4), 0, length(substr(subbranch_code, 4))-length(short_div_code))      " +
            "                    end as osb_code,      " +
            "                    case       " +
            "                      when cast(substr(substr(subbranch_code, 4), 0, length(substr(subbranch_code, 4))-length(short_div_code)) as int) = 0 then ''      " +
            "                      else short_div_code      " +
            "                    end as vsp_code,      " +
            "                    div_sk,      " +
            "                    sid,      " +
            "                    div_open_dt      " +
            "                  FROM       " +
            "                    usl_vspc_idl_snp.div_      " +
            "                  where      " +
            "                    NOT COALESCE(deleted_flag, FALSE)      " +
            "                         " +
            "                ) vspc       " +
            "              ) vspc      " +
            "            ) vspc      " +
            "            where      " +
            "              rn = 1      " +
            "          ) vspc_place      " +
            "            on coalesce(substr('0000000000' || coalesce(nullif(split(div_place.sid, '\\\\|')[0], 'NULL'), ''), -10), 'null') = coalesce(vspc_place.tb_code, 'null')      " +
            "            and coalesce(substr('0000000000' || coalesce(nullif(split(div_place.sid, '\\\\|')[1], 'NULL'), ''), -10), 'null') = coalesce(vspc_place.osb_code, 'null')      " +
            "            and coalesce(substr('0000000000' || coalesce(nullif(split(div_place.sid, '\\\\|')[2], 'NULL'), ''), -10), 'null') = coalesce(vspc_place.vsp_code, 'null')      " +
            "          left join (      " +
            "              select       " +
            "                  distinct *      " +
            "              from       " +
            "                  usl_self_srv_devices_ndl_parus_snp.self_service_device_status WHERE NOT COALESCE(deleted_flag, FALSE)     " +
            "          ) self_service_device_status      " +
            "          ON       " +
            "              self_service_device_h.status_self_service_device_status_sk = self_service_device_status.self_service_device_status_sk      " +
            "          left join (      " +
            "              select       " +
            "                  distinct *      " +
            "              from       " +
            "                  usl_self_srv_devices_ndl_parus_snp.self_service_device_condition WHERE NOT COALESCE(deleted_flag, FALSE)     " +
            "          ) self_service_device_condition      " +
            "          ON       " +
            "              self_service_device_h.condition_self_service_device_condition_sk = self_service_device_condition.self_service_device_condition_sk      " +
            "          left join (      " +
            "              select       " +
            "                  distinct *      " +
            "              from       " +
            "                  usl_self_srv_devices_ndl_parus_snp.self_service_device_model WHERE NOT COALESCE(deleted_flag, FALSE)     " +
            "          ) self_service_device_model      " +
            "          ON       " +
            "              self_service_device_h.model_self_service_device_model_sk = self_service_device_model.self_service_device_model_sk " +
            " ) as t_main " +
            " full join ( " +
            "         select  distinct      " +
            "                 null as network_addr_val,      " +
            "                 null as software_version_txt,      " +
            "                 null as block_flag,      " +
            "                 null as barcode_reader_flag,      " +
            "                 null as audio_out_flag,      " +
            "                 null as nfc_flag,      " +
            "                 null as owner_name,      " +
            "                 null as self_service_device_status_sid,      " +
            "                 null as self_service_device_condition_sid,      " +
            "                 null as self_service_device_model_sid,      " +
            "                 null as self_service_device_place_access_interval_schedule_client_txt,      " +
            "                 null as self_service_device_place_access_interval_schedule_inkas_txt,      " +
            "                 null as self_service_device_place_access_interval_schedule_flm_txt,      " +
            "                 null as self_service_device_place_access_interval_schedule_slm_txt,      " +
            "                 null as self_collection_flag,      " +
            "                 null as self_service_device_button_screen_flag,      " +
            "                 null as cash_accept_module_active_flag,      " +
            "                 null as self_service_device_portable_flag,      " +
            "                 null as self_service_device_touch_screen_flag,      " +
            "                 null as div_owner_sid,      " +
            "                 null as div_place_sid,      " +
            "                 sid as self_service_device_sid,      " +
            "                 null as addr_place_sid,      " +
            "                 null as vspc_owner_sid,      " +
            "                 null as vspc_owner_div_sk,      " +
            "                 null as vspc_place_sid,      " +
            "                 null as vspc_place_div_sk     " +
            "         from          " +
            "                 " + STG_SCHEMA + "." + CHG_SELFSERVICEDEVICETPS + " " +
            "         where          " +
            "                 nullif(trim(sid), '') is not null   " +
            " ) as t_add " +
            "         on t_main.self_service_device_sid = t_add.self_service_device_sid ";
    }
}
