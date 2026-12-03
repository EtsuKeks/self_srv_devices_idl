package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_ADDR;

public class ChgAddrTransformation extends BaseTransformation {

    public static final String CODE = CHG_ADDR;

    public ChgAddrTransformation(App app) {
        super(app, CODE);
    }

    @Override
    public void run() {
        SparkSession spark = SparkSession.active();
        Dataset<Row> preselect = spark.sql(getPreselectSQL()).distinct();
        PreloadSupport.writeStgTable(STG_SCHEMA, CODE, preselect);
    }

    public static String getPreselectSQL() {
        return " SELECT  " +
            "     addr.src_txt as addr_src_txt,  " +
            "     addr.idx_num as addr_idx_num,  " +
            "     addr.sid,  " +
            "     rus_fed_subj_gold.sid as rus_fed_subj_sid_gold,  " +
            "     rus_fed_subj.rus_fed_subj_code as rus_fed_subj_code,  " +
            "     rus_fed_subj.sid_normal as rus_fed_subj_sid,  " +
            "     fias_rgn_type.sid as fias_rgn_type_sid,  " +
            "     addr.reg_addr_name,  " +
            "     addr.district_name,  " +
            "     fias_district_type.sid as fias_district_type_sid,  " +
            "     addr.city_name,  " +
            "     fias_city_type.sid as fias_city_type_sid,  " +
            "     addr.locty_name,  " +
            "     fias_locty_type.sid as fias_locty_type_sid,  " +
            "     addr.street_name,  " +
            "     fias_street_type.sid as fias_street_type_sid,  " +
            "     addr.kladr_code,  " +
            "     addr.fias_code,  " +
            "     okato2_gold.sid as okato2_sid_gold,  " +
            "     okato2.sid as okato2_sid,  " +
            "     okato2.code as okato2_code,  " +
            "     addr.sid as addr_sid,  " +
            "     oktmo2_gold.sid as oktmo2_sid_gold,  " +
            "     oktmo2.sid as oktmo2_sid,  " +
            "     oktmo2.code as oktmo2_code,  " +
            "     cntry_gold.sid as cntry_sid_gold,  " +
            "     cntry.digital_code as cntry_digital_code,  " +
            "     cntry.sid as cntry_sid  " +
            " FROM   " +
            "     usl_self_srv_devices_ndl_parus_snp.addr as addr  " +
            " left join (  " +
            "     select   " +
            "         *,  " +
            "         case when lower(sid) like '%коми%пермят' then 'комипермят'   " +
            "          when lower(sid) like '%коми' then 'коми'  " +
            "          when lower(sid) like '%крым%' then 'крым' " +
            "          when lower(sid) like '%тыва%' then 'тыва' " +
            "          when lower(sid) like '%сахалин%' then 'сахалин' " +
            "          when lower(sid) like '%саха%' then 'саха' " +
            "          when lower(sid) like '%петербург%' then 'петербург' " +
            "          when lower(sid) like '%москва%' then 'москва' " +
            "          when lower(sid) like '%севастополь%' then 'севастополь' " +
            "          when lower(sid) like '%усть%' then 'усть' " +
            "          when lower(sid) like '%ханты%' then 'ханты' " +
            "          when lower(sid) like '%таймырский%' then 'таймырский' " +
            "          when lower(sid) like '%луганск%' then 'луганск' " +
            "          when lower(sid) like '%донецк%' then 'донецк' " +
            "          when lower(sid) like '%алтайский%' then 'алтайский' " +
            "          when lower(sid) like '%алтай%' then 'алтай' " +
            "          when lower(sid) like '%краснодар%' then 'краснодарский' " +
            "          when lower(sid) like '%красноярс%' then 'красноярский' " +
            "         else substring(trim(replace(replace(replace(replace(replace(replace(lower(replace(replace(sid, '/', ''), '-', '')), 'республика', ''), 'край', ''), 'область', ''), 'автономный округ', ''), 'автономная', ''), 'автономный', '')), 0, 5) end as sid_normal  " +
            "     from   " +
            "         usl_self_srv_devices_ndl_parus_snp.rus_fed_subj as rus_fed_subj where NOT COALESCE(deleted_flag, FALSE)  " +
            " ) rus_fed_subj  " +
            " ON   " +
            "     addr.rus_fed_subj_sk = rus_fed_subj.rus_fed_subj_sk  " +
            " left join (  " +
            "     select   " +
            "         *  " +
            "     from   " +
            "         usl_self_srv_devices_ndl_parus_snp.fias_rgn_type as fias_rgn_type where NOT COALESCE(deleted_flag, FALSE)  " +
            " ) fias_rgn_type  " +
            " ON   " +
            "     addr.fias_rgn_type_sk = fias_rgn_type.fias_rgn_type_sk  " +
            " left join (  " +
            "     select   " +
            "         *  " +
            "     from   " +
            "         usl_self_srv_devices_ndl_parus_snp.fias_district_type as fias_district_type where NOT COALESCE(deleted_flag, FALSE)  " +
            " ) fias_district_type  " +
            " ON   " +
            "     addr.fias_district_type_sk = fias_district_type.fias_district_type_sk  " +
            " left join (  " +
            "     select   " +
            "         *  " +
            "     from   " +
            "         usl_self_srv_devices_ndl_parus_snp.fias_city_type as fias_city_type where NOT COALESCE(deleted_flag, FALSE)  " +
            " ) fias_city_type  " +
            " ON   " +
            "     addr.fias_city_type_sk = fias_city_type.fias_city_type_sk  " +
            " left join (  " +
            "     select   " +
            "         *  " +
            "     from   " +
            "         usl_self_srv_devices_ndl_parus_snp.fias_locty_type as fias_locty_type where NOT COALESCE(deleted_flag, FALSE)  " +
            " ) fias_locty_type  " +
            " ON   " +
            "     addr.fias_locty_type_sk = fias_locty_type.fias_locty_type_sk  " +
            " left join (  " +
            "     select   " +
            "         *  " +
            "     from   " +
            "         usl_self_srv_devices_ndl_parus_snp.fias_street_type as fias_street_type where NOT COALESCE(deleted_flag, FALSE)  " +
            " ) fias_street_type  " +
            " ON   " +
            "     addr.fias_street_type_sk = fias_street_type.fias_street_type_sk  " +
            " left join (  " +
            "     select   " +
            "         *  " +
            "     from   " +
            "         usl_self_srv_devices_ndl_parus_snp.okato2 as okato2 where NOT COALESCE(deleted_flag, FALSE)  " +
            " ) okato2  " +
            " ON   " +
            "     addr.okato2_sk = okato2.okato2_sk  " +
            " left join (  " +
            "     select   " +
            "         *  " +
            "     from   " +
            "         usl_self_srv_devices_ndl_parus_snp.oktmo2 as oktmo2 where NOT COALESCE(deleted_flag, FALSE)  " +
            " ) oktmo2  " +
            " ON   " +
            "     addr.addr_oktmo2_sk = oktmo2.oktmo2_sk  " +
            " left join (  " +
            "     select   " +
            "         *  " +
            "     from   " +
            "         usl_self_srv_devices_ndl_parus_snp.cntry as cntry where NOT COALESCE(deleted_flag, FALSE)  " +
            " ) cntry  " +
            " ON   " +
            "     addr.cntry_sk = cntry.cntry_sk  " +
            " left join (  " +
            "     select   " +
            "         okato2.okato2_sk,  " +
            "         okato2.sid  " +
            "     from   " +
            "         usl_rdm_idl_spark_snp.okato2  " +
            "     inner join   " +
            "         usl_rdm_idl_spark_snp.okato2_h  " +
            "             on okato2.okato2_sk = okato2_h.okato2_sk  " +
            "             and current_date() >= okato2_h.start_dt " +
            "             and current_date() <= okato2_h.end_dt " +
            "         where   " +
            "             NOT COALESCE(okato2.deleted_flag, FALSE)    " +
            "                 " +
            " ) okato2_gold  " +
            "     on okato2.sid = okato2_gold.sid  " +
            " left join (  " +
            "     select   " +
            "         oktmo2.oktmo2_sk,  " +
            "         oktmo2.sid  " +
            "     from   " +
            "         usl_rdm_idl_spark_snp.oktmo2  " +
            "     inner join   " +
            "         usl_rdm_idl_spark_snp.oktmo2_h  " +
            "             on oktmo2.oktmo2_sk = oktmo2_h.oktmo2_sk  " +
            "             and current_date >= oktmo2_h.start_dt " +
            "             and current_date <= oktmo2_h.end_dt " +
            "         where   " +
            "             NOT COALESCE(oktmo2.deleted_flag, FALSE)   " +
            "                 " +
            " ) oktmo2_gold  " +
            "     on oktmo2.sid = oktmo2_gold.sid  " +
            " left join (  " +
            "     select   " +
            "         rus_fed_subj.rus_fed_subj_sk,  " +
            "         rus_fed_subj.sid,  " +
            "          case when lower(rus_fed_subj_full_name) like '%коми%пермят' then 'комипермят'    " +
            "          when lower(rus_fed_subj_full_name) like '%коми' then 'коми'   " +
            "          when lower(rus_fed_subj_full_name) like '%крым%' then 'крым' " +
            "          when lower(rus_fed_subj_full_name) like '%тыва%' then 'тыва' " +
            "          when lower(rus_fed_subj_full_name) like '%сахалин%' then 'сахалин' " +
            "          when lower(rus_fed_subj_full_name) like '%саха%' then 'саха' " +
            "          when lower(rus_fed_subj_full_name) like '%петербург%' then 'петербург' " +
            "          when lower(rus_fed_subj_full_name) like '%москва%' then 'москва' " +
            "          when lower(rus_fed_subj_full_name) like '%севастополь%' then 'севастополь' " +
            "          when lower(rus_fed_subj_full_name) like '%усть%' then 'усть' " +
            "          when lower(rus_fed_subj_full_name) like '%ханты%' then 'ханты' " +
            "          when lower(rus_fed_subj_full_name) like '%таймырский%' then 'таймырский' " +
            "          when lower(rus_fed_subj_full_name) like '%луганск%' then 'луганск' " +
            "          when lower(rus_fed_subj_full_name) like '%донецк%' then 'донецк' " +
            "          when lower(rus_fed_subj_full_name) like '%алтайский%' then 'алтайский' " +
            "          when lower(rus_fed_subj_full_name) like '%алтай%' then 'алтай' " +
            "          when lower(rus_fed_subj_full_name) like '%краснодар%' then 'краснодарский' " +
            "          when lower(rus_fed_subj_full_name) like '%красноярс%' then 'красноярский' " +
            "         else substring(trim(replace(replace(replace(replace(replace(replace(lower(replace(replace(rus_fed_subj_h.rus_fed_subj_full_name, '/', ''), '-', '')), 'республика', ''), 'край', ''), 'область', ''), 'автономный округ', ''), 'автономная', ''), 'автономный', '')), 0, 5) end as rus_fed_subj_full_name  " +
            "     from   " +
            "         usl_rdm_idl_spark_snp.rus_fed_subj  " +
            "     inner join   " +
            "         usl_rdm_idl_spark_snp.rus_fed_subj_h  " +
            "             on rus_fed_subj.rus_fed_subj_sk = rus_fed_subj_h.rus_fed_subj_sk  " +
            "             and current_date >= rus_fed_subj_h.start_dt  " +
            "             and current_date <= rus_fed_subj_h.end_dt " +
            "         where   " +
            "             NOT COALESCE(rus_fed_subj.deleted_flag, FALSE)   " +
            "                 " +
            " ) rus_fed_subj_gold  " +
            "     on rus_fed_subj.sid_normal = rus_fed_subj_gold.rus_fed_subj_full_name  " +
            " left join (  " +
            "     select   " +
            "         cntry.cntry_sk,  " +
            "         cntry.sid  " +
            "     from   " +
            "         usl_rdm_idl_spark_snp.cntry  " +
            "     inner join   " +
            "         usl_rdm_idl_spark_snp.cntry_h  " +
            "             on cntry.cntry_sk = cntry_h.cntry_sk  " +
            "             and current_date >= cntry_h.start_dt  " +
            "             and current_date <= cntry_h.end_dt  " +
            "         where   " +
            "             NOT COALESCE(cntry.deleted_flag, FALSE)   " +
            "                 " +
            " ) cntry_gold  " +
            "     on cntry.sid = cntry_gold.sid  " +
            "     where NOT COALESCE(addr.deleted_flag, FALSE) ";
    }
}
