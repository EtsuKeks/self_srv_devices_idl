package ru.sberbank.bigdata.dffess.ssd.transformations.preload;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import ru.sberbank.bigdata.dffess.ssd.common.BaseTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.CHG_DIV;

public class ChgDivTransformation extends BaseTransformation {

    public static final String CODE = CHG_DIV;

    public ChgDivTransformation(App app) {
        super(app, CODE);
    }

    @Override
    public void run() {
        SparkSession spark = SparkSession.active();
        Dataset<Row> preselect = spark.sql(getPreselectSQL()).distinct();
        PreloadSupport.writeStgTable(STG_SCHEMA, CODE, preselect);
    }

    public static String getPreselectSQL() {
        return "select   " +
                "    div_.code as div_code,  " +
                "    vspc.sid as vspc_sid,  " +
                "    vspc.div_sk as vspc_div_sk,  " +
                "    div_.sid as div_sid,  " +
                "    legal_addr.sid as legal_addr_sid " +
                "from (  " +
                "    select  " +
                "        distinct *  " +
                "    from   " +
                "        usl_self_srv_devices_ndl_parus_snp.div_ as div_ WHERE NOT COALESCE(deleted_flag, FALSE) " +
                ") div_  " +
                " left join ( " +
                "       select distinct  * from  " +
                "       usl_self_srv_devices_ndl_parus_snp.addr as addr WHERE NOT COALESCE(deleted_flag, FALSE) " +
                " ) legal_addr " +
                "    on div_.legal_addr_sk = legal_addr.addr_sk " +
                "left join (  " +
                "  select distinct  " +
                "    tb_code,  " +
                "    osb_code,  " +
                "    vsp_code,  " +
                "    div_sk,  " +
                "    sid,  " +
                "    rn   " +
                "  from (  " +
                "    select   " +
                "      substr('0000000000' || tb_code, -10) as tb_code,  " +
                "      substr('0000000000' || osb_code, -10) as osb_code,  " +
                "      substr('0000000000' || vsp_code, -10) as vsp_code,  " +
                "      div_sk,  " +
                "      sid,  " +
                "      row_number() over (  " +
                "        partition by   " +
                "          substr('0000000000' || tb_code, -10),  " +
                "          substr('0000000000' || osb_code, -10),  " +
                "          substr('0000000000' || vsp_code, -10)  " +
                "        order by   " +
                "          div_open_dt desc  " +
                "      ) as rn  " +
                "    from (  " +
                "      select  " +
                "        tb_code,  " +
                "        case   " +
                "          when length(subbranch_code) <= 3 then ''  " +
                "          when osb_code = '' then vsp_code   " +
                "          else osb_code   " +
                "        end as osb_code,  " +
                "        case   " +
                "          when osb_code = '' then ''   " +
                "          else vsp_code   " +
                "        end as vsp_code,  " +
                "        div_sk,  " +
                "        sid,  " +
                "        div_open_dt  " +
                "      from (  " +
                "        SELECT   " +
                "          subbranch_code,  " +
                "          substr(subbranch_code, 0, 3) as tb_code,  " +
                "          case   " +
                "            when cast(substr(substr(subbranch_code, 4), 0, length(substr(subbranch_code, 4))-length(short_div_code)) as int) = 0 then substr(subbranch_code, 4)  " +
                "            else substr(substr(subbranch_code, 4), 0, length(substr(subbranch_code, 4))-length(short_div_code))  " +
                "          end as osb_code,  " +
                "          case   " +
                "            when cast(substr(substr(subbranch_code, 4), 0, length(substr(subbranch_code, 4))-length(short_div_code)) as int) = 0 then ''  " +
                "            else short_div_code  " +
                "          end as vsp_code,  " +
                "          div_sk,  " +
                "          sid,  " +
                "          div_open_dt  " +
                "        FROM   " +
                "          usl_vspc_idl_snp.div_  " +
                "     where  " +
                "            NOT COALESCE(deleted_flag, FALSE)  " +
                "              " +
                "      ) vspc   " +
                "    ) vspc  " +
                "  ) vspc  " +
                "  where  " +
                "    rn = 1  " +
                ") vspc  " +
                "  on coalesce(substr('0000000000' || coalesce(nullif(split(div_.sid, '\\\\|')[0], 'NULL'), ''), -10), 'null') = coalesce(vspc.tb_code, 'null')  " +
                "  and coalesce(substr('0000000000' || coalesce(nullif(split(div_.sid, '\\\\|')[1], 'NULL'), ''), -10), 'null') = coalesce(vspc.osb_code, 'null')  " +
                "  and coalesce(substr('0000000000' || coalesce(nullif(split(div_.sid, '\\\\|')[2], 'NULL'), ''), -10), 'null') = coalesce(vspc.vsp_code, 'null')  " +
                "  where vspc.sid is null ";
    }
}
