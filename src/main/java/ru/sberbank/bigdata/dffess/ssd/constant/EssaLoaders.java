package ru.sberbank.bigdata.dffess.ssd.constant;

import ru.sberbank.bigdata.dffess.ssd.compat.CompatTables.EssaLoader;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static ru.sberbank.bigdata.dffess.ssd.constant.TablesName.*;

/**
 * Загрузчик ESSA-версии витрины у каждой публикуемой таблицы.
 * По нему слой совместимости повторяет поведение ESSA при публикации. Ключ — код трансформации.
 */
public final class EssaLoaders {

    public static final Map<String, EssaLoader> BY_TRANSFORMATION;

    static {
        Map<String, EssaLoader> m = new HashMap<>();

        // 24 HUB_SNP (trans — партиционированный с cutDays())
        m.put(ADDR, EssaLoader.HUB_SNP);
        m.put(ADDRBUILDING, EssaLoader.HUB_SNP);
        m.put(ADDRPLACE, EssaLoader.HUB_SNP);
        m.put(ADDRPLACEMENT, EssaLoader.HUB_SNP);
        m.put(ASAPARTMENTTYPES, EssaLoader.HUB_SNP);
        m.put(ASHOUSETYPES, EssaLoader.HUB_SNP);
        m.put(CNTRY, EssaLoader.HUB_SNP);
        m.put(CRNCY, EssaLoader.HUB_SNP);
        m.put(DIV, EssaLoader.HUB_SNP);
        m.put(FIASCITYTYPE, EssaLoader.HUB_SNP);
        m.put(FIASDISTRICTTYPE, EssaLoader.HUB_SNP);
        m.put(FIASLOCTYTYPE, EssaLoader.HUB_SNP);
        m.put(FIASRGNTYPE, EssaLoader.HUB_SNP);
        m.put(FIASSTREETTYPE, EssaLoader.HUB_SNP);
        m.put(GEOPOINT, EssaLoader.HUB_SNP);
        m.put(OKATO2, EssaLoader.HUB_SNP);
        m.put(OKTMO2, EssaLoader.HUB_SNP);
        m.put(RUSFEDSUBJ, EssaLoader.HUB_SNP);
        m.put(SELFSERVICEDEVICE, EssaLoader.HUB_SNP);
        m.put(SELFSERVICEDEVICECONDITION, EssaLoader.HUB_SNP);
        m.put(SELFSERVICEDEVICEMODEL, EssaLoader.HUB_SNP);
        m.put(SELFSERVICEDEVICESTATUS, EssaLoader.HUB_SNP);
        m.put(SELFSERVICEDEVICETYPE, EssaLoader.HUB_SNP);
        m.put(TRANS, EssaLoader.HUB_SNP);

        // 3 HIST_SNP (кэш закрытий в stg.loader_cache_<таблица>)
        m.put(ASAPARTMENTTYPESH, EssaLoader.HIST_SNP);
        m.put(ASHOUSETYPESH, EssaLoader.HIST_SNP);
        m.put(DIVH, EssaLoader.HIST_SNP);

        // 2 HIST_DIFF (в ESSA DataLoaderLinkHistDiff — для поправок то же, что HIST_DIFF)
        m.put(GEOPOINTADDR, EssaLoader.HIST_DIFF);
        m.put(SELFSERVICEDEVICECURRENCY, EssaLoader.HIST_DIFF);

        // 1 HIST_MIX (ctl_validfrom = start_dt на INIT)
        m.put(SELFSERVICEDEVICEH, EssaLoader.HIST_MIX);

        BY_TRANSFORMATION = Collections.unmodifiableMap(m);
    }

    private EssaLoaders() {
    }
}
