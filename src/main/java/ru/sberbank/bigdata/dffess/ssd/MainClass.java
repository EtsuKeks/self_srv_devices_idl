package ru.sberbank.bigdata.dffess.ssd;

import org.apache.commons.lang3.exception.ExceptionUtils;
import ru.sberbank.bigdata.dffess.ssd.compat.guard.StartupSelfCheck;
import ru.sberbank.bigdata.dffess.ssd.transformations.*;
import ru.sberbank.bigdata.dffess.ssd.transformations.preload.*;
import ru.sberbank.bigdata.sl.rt.core.App;
import ru.sberbank.bigdata.sl.rt.core.Transformation;
import ru.sberbank.bigdata.sl.rt.core.exceptions.AppException;
import ru.sberbank.bigdata.sl.rt.logger.core.LogMessage;
import ru.sberbank.bigdata.sl.rt.util.RtfwLogger;

import static ru.sberbank.bigdata.sl.rt.core.CoreLogMessageBuilder.CORE_021;
import static ru.sberbank.bigdata.sl.rt.core.CoreLogMessageBuilder.CORE_002;
import static ru.sberbank.bigdata.sl.rt.util.Constants.RTFW_SPAWNED_APP_CODE_ENV;

public class MainClass {

    public static void main(String... args) {
        try {
            // под RtfwLauncher (StartLauncher.sh) терминальное приложение — лаунчер
            App app = App.create("main", args)
                .terminator(System.getenv(RTFW_SPAWNED_APP_CODE_ENV) == null)
                .autoSparkSession(true).build();
            StartupSelfCheck.verifyOrDie(app);
            // как ESSA: новые партиции регистрировать без обхода файлов всех партиций при recoverPartitions - так быстрее при большом числе партиций, пишущихся за многие ctl_loading-и.
            app.getSparkSession().conf().set("spark.sql.hive.gatherFastStats", "false");

            // --- Preload (32 stg-трансформации) ---
            Transformation chgAddrBuilding = new ChgAddrBuildingTransformation(app);
            Transformation chgAddrPlacement = new ChgAddrPlacementTransformation(app);
            Transformation chgAddrPlace = new ChgAddrPlaceTransformation(app);
            Transformation chgAddr = new ChgAddrTransformation(app);
            Transformation chgAsApartmentTypesGold = new ChgAsApartmentTypesGoldTransformation(app);
            Transformation chgAsHouseTypesGold = new ChgAsHouseTypesGoldTransformation(app);
            Transformation chgCntry = new ChgCntryTransformation(app);
            Transformation chgCrncyDirty = new ChgCrncyDirtyTransformation(app);
            Transformation chgCrncy = new ChgCrncyTransformation(app);
            Transformation chgDivH = new ChgDivHTransformation(app);
            Transformation chgDiv = new ChgDivTransformation(app);
            Transformation chgFiasCityType = new ChgFiasCityTypeTransformation(app);
            Transformation chgFiasDistrictType = new ChgFiasDistrictTypeTransformation(app);
            Transformation chgFiasLoctyType = new ChgFiasLoctyTypeTransformation(app);
            Transformation chgFiasRgnType = new ChgFiasRgnTypeTransformation(app);
            Transformation chgFiasStreetType = new ChgFiasStreetTypeTransformation(app);
            Transformation chgGeoPointAddr = new ChgGeoPointAddrTransformation(app);
            Transformation chgGeoPoint = new ChgGeoPointTransformation(app);
            Transformation chgOkato2 = new ChgOkato2Transformation(app);
            Transformation chgOktmo2 = new ChgOktmo2Transformation(app);
            Transformation chgRusFedSubj = new ChgRusFedSubjTransformation(app);
            Transformation chgSelfServiceDeviceCondition = new ChgSelfServiceDeviceConditionTransformation(app);
            Transformation chgSelfServiceDeviceCurrency = new ChgSelfServiceDeviceCurrencyTransformation(app);
            Transformation chgSelfServiceDeviceFull = new ChgSelfServiceDeviceFullTransformation(app);
            Transformation chgSelfServiceDeviceH = new ChgSelfServiceDeviceHTransformation(app);
            Transformation chgSelfServiceDeviceModel = new ChgSelfServiceDeviceModelTransformation(app);
            Transformation chgSelfServiceDeviceStatus = new ChgSelfServiceDeviceStatusTransformation(app);
            Transformation chgSelfServiceDeviceTps = new ChgSelfServiceDeviceTpsTransformation(app);
            Transformation chgSelfServiceDevice = new ChgSelfServiceDeviceTransformation(app);
            Transformation chgSelfServiceDeviceType = new ChgSelfServiceDeviceTypeTransformation(app);
            Transformation chgTps = new ChgTpsTransformation(app);
            Transformation chgTypeMapping = new ChgTypeMappingTransformation(app);

            // --- Target (30 публикуемых трансформаций) ---
            Transformation addrBuilding = new AddrBuildingTransformation(app);
            Transformation addrPlacement = new AddrPlacementTransformation(app);
            Transformation addrPlace = new AddrPlaceTransformation(app);
            Transformation addr = new AddrTransformation(app);
            Transformation asApartmentTypesH = new AsApartmentTypesHTransformation(app);
            Transformation asApartmentTypes = new AsApartmentTypesTransformation(app);
            Transformation asHouseTypesH = new AsHouseTypesHTransformation(app);
            Transformation asHouseTypes = new AsHouseTypesTransformation(app);
            Transformation cntry = new CntryTransformation(app);
            Transformation crncy = new CrncyTransformation(app);
            Transformation divH = new DivHTransformation(app);
            Transformation div = new DivTransformation(app);
            Transformation fiasCityType = new FiasCityTypeTransformation(app);
            Transformation fiasDistrictType = new FiasDistrictTypeTransformation(app);
            Transformation fiasLoctyType = new FiasLoctyTypeTransformation(app);
            Transformation fiasRgnType = new FiasRgnTypeTransformation(app);
            Transformation fiasStreetType = new FiasStreetTypeTransformation(app);
            Transformation geoPointAddr = new GeoPointAddrTransformation(app);
            Transformation geoPoint = new GeoPointTransformation(app);
            Transformation okato2 = new Okato2Transformation(app);
            Transformation oktmo2 = new Oktmo2Transformation(app);
            Transformation rusFedSubj = new RusFedSubjTransformation(app);
            Transformation selfServiceDeviceCondition = new SelfServiceDeviceConditionTransformation(app);
            Transformation selfServiceDeviceCurrency = new SelfServiceDeviceCurrencyTransformation(app);
            Transformation selfServiceDeviceH = new SelfServiceDeviceHTransformation(app);
            Transformation selfServiceDeviceModel = new SelfServiceDeviceModelTransformation(app);
            Transformation selfServiceDeviceStatus = new SelfServiceDeviceStatusTransformation(app);
            Transformation selfServiceDevice = new SelfServiceDeviceTransformation(app);
            Transformation selfServiceDeviceType = new SelfServiceDeviceTypeTransformation(app);
            Transformation trans = new TransTransformation(app);

            // --- Минимальный DAG (транзитивное сокращение по уровням сверху вниз) ---
            // Как проверять глазами в IDE:
            // 1. Уровень 0 (21 корневой preload без addPredecessors) стартует сразу — их SQL не читает stg.*.
            // 2. Каждый предок внутри addPredecessors(...) объявлен в этом блоке строго ВЫШЕ (визуально доказывает
            //    отсутствие циклов) либо относится к уровню 0.
            // 3. В каждой строке — только реальные входы файла (SQL/readTable stg.* и чужие init-сущности из addSk);
            //    опущенные транзитивные входы подписаны цепочкой из имён переменных. У таблиц *_h нет своего *_sk
            //    (ключи в ССК создаёт их хаб), поэтому дочерние таблицы ждут хаб, а не *_h.
            // Уровень 1 (19: 9 preload + 10 target)
            chgAsApartmentTypesGold.addPredecessors(chgTypeMapping);
            chgAsHouseTypesGold.addPredecessors(chgTypeMapping);
            chgCntry.addPredecessors(chgAddr);
            chgOkato2.addPredecessors(chgAddr);
            chgOktmo2.addPredecessors(chgAddr);
            chgRusFedSubj.addPredecessors(chgAddr);
            chgSelfServiceDeviceFull.addPredecessors(chgSelfServiceDevice, chgSelfServiceDeviceTps);
            chgSelfServiceDeviceH.addPredecessors(chgSelfServiceDeviceTps);
            chgTps.addPredecessors(chgCrncy, chgSelfServiceDeviceTps); // TODO
            crncy.addPredecessors(chgCrncyDirty);
            fiasCityType.addPredecessors(chgFiasCityType);
            fiasDistrictType.addPredecessors(chgFiasDistrictType);
            fiasLoctyType.addPredecessors(chgFiasLoctyType);
            fiasRgnType.addPredecessors(chgFiasRgnType);
            fiasStreetType.addPredecessors(chgFiasStreetType);
            geoPoint.addPredecessors(chgGeoPoint);
            selfServiceDeviceCondition.addPredecessors(chgSelfServiceDeviceCondition);
            selfServiceDeviceStatus.addPredecessors(chgSelfServiceDeviceStatus);
            selfServiceDeviceType.addPredecessors(chgSelfServiceDeviceType);

            // Уровень 2 (10: 2 preload + 8 target)
            asApartmentTypes.addPredecessors(chgAsApartmentTypesGold);
            asHouseTypes.addPredecessors(chgAsHouseTypesGold);
            chgAddrBuilding.addPredecessors(chgAsHouseTypesGold);
            chgAddrPlacement.addPredecessors(chgAsApartmentTypesGold);
            cntry.addPredecessors(chgCntry);
            okato2.addPredecessors(chgOkato2);
            oktmo2.addPredecessors(chgOktmo2);
            rusFedSubj.addPredecessors(chgRusFedSubj);
            selfServiceDevice.addPredecessors(chgSelfServiceDeviceFull);
            selfServiceDeviceModel.addPredecessors(chgSelfServiceDeviceModel, selfServiceDeviceType);

            // Уровень 3 (5 target)
            // chgAddr транз. через cntry -> chgCntry (и okato2/oktmo2/rusFedSubj)
            addr.addPredecessors(
                cntry, fiasCityType, fiasDistrictType, fiasLoctyType, fiasRgnType, fiasStreetType,
                okato2, oktmo2, rusFedSubj
            );
            // chgAsApartmentTypesGold транз. через asApartmentTypes
            asApartmentTypesH.addPredecessors(asApartmentTypes);
            // chgAsHouseTypesGold транз. через asHouseTypes
            asHouseTypesH.addPredecessors(asHouseTypes);
            selfServiceDeviceCurrency.addPredecessors(chgSelfServiceDeviceCurrency, crncy, selfServiceDevice);
            trans.addPredecessors(chgTps, crncy, selfServiceDevice);

            // Уровень 4 (5 target)
            addrBuilding.addPredecessors(addr, asHouseTypes, chgAddrBuilding);
            addrPlace.addPredecessors(addr, chgAddrPlace);
            addrPlacement.addPredecessors(addr, asApartmentTypes, chgAddrPlacement);
            div.addPredecessors(addr, chgDiv);
            geoPointAddr.addPredecessors(addr, chgGeoPointAddr, geoPoint);

            // Уровень 5 (2 target)
            // addr транз. через div -> addr
            divH.addPredecessors(chgDivH, div);
            selfServiceDeviceH.addPredecessors(
                addrPlace, chgSelfServiceDeviceH, div,
                selfServiceDevice, selfServiceDeviceCondition, selfServiceDeviceModel, selfServiceDeviceStatus
            );

            // Регистрация всех 62 трансформаций (32 preload + 30 target)
            Transformation[] all = {
                chgAddrBuilding, chgAddrPlacement, chgAddrPlace, chgAddr,
                chgAsApartmentTypesGold, chgAsHouseTypesGold,
                chgCntry, chgCrncyDirty, chgCrncy,
                chgDivH, chgDiv,
                chgFiasCityType, chgFiasDistrictType, chgFiasLoctyType, chgFiasRgnType, chgFiasStreetType,
                chgGeoPointAddr, chgGeoPoint,
                chgOkato2, chgOktmo2, chgRusFedSubj,
                chgSelfServiceDeviceCondition, chgSelfServiceDeviceCurrency, chgSelfServiceDeviceFull,
                chgSelfServiceDeviceH, chgSelfServiceDeviceModel, chgSelfServiceDeviceStatus,
                chgSelfServiceDeviceTps, chgSelfServiceDevice, chgSelfServiceDeviceType,
                chgTps, chgTypeMapping,
                addrBuilding, addrPlacement, addrPlace, addr,
                asApartmentTypesH, asApartmentTypes, asHouseTypesH, asHouseTypes,
                cntry, crncy,
                divH, div,
                fiasCityType, fiasDistrictType, fiasLoctyType, fiasRgnType, fiasStreetType,
                geoPointAddr, geoPoint,
                okato2, oktmo2, rusFedSubj,
                selfServiceDeviceCondition, selfServiceDeviceCurrency, selfServiceDeviceH,
                selfServiceDeviceModel, selfServiceDeviceStatus, selfServiceDevice, selfServiceDeviceType,
                trans
            };
            for (Transformation t : all) {
                app.addTransformation(t);
            }

            app.run();
        } catch (StartupSelfCheck.SetupCrash e) {
            LogMessage logMessage = CORE_002(ExceptionUtils.getStackTrace(e));
            RtfwLogger.log(logMessage);
        } catch (Exception e) {
            LogMessage logMessage = CORE_021(ExceptionUtils.getStackTrace(e));
            RtfwLogger.log(logMessage);
            throw new AppException(logMessage);
        }
    }
}
