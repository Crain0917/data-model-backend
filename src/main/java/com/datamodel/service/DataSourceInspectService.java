package com.datamodel.service;

import com.datamodel.common.BizException;
import com.datamodel.common.ErrorCode;
import com.datamodel.common.crypto.AesGcmCipher;
import com.datamodel.domain.DataSourceEntity;
import com.datamodel.dto.ColumnInfo;
import com.datamodel.dto.TableInfo;
import com.datamodel.dto.TestConnectionResult;
import com.datamodel.service.connector.ConnectionErrorClassifier;
import com.datamodel.service.connector.JdbcConnector;
import com.datamodel.service.doris.TypeMappingRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Service
public class DataSourceInspectService {

    private static final Logger log = LoggerFactory.getLogger(DataSourceInspectService.class);

    private final DataSourceService dataSourceService;
    private final AesGcmCipher aesGcmCipher;
    private final JdbcConnector jdbcConnector;
    private final SchemaCacheService schemaCacheService;
    private final TypeMappingRegistry typeMappingRegistry;

    public DataSourceInspectService(DataSourceService dataSourceService,
                                    AesGcmCipher aesGcmCipher,
                                    JdbcConnector jdbcConnector,
                                    SchemaCacheService schemaCacheService,
                                    TypeMappingRegistry typeMappingRegistry) {
        this.dataSourceService = dataSourceService;
        this.aesGcmCipher = aesGcmCipher;
        this.jdbcConnector = jdbcConnector;
        this.schemaCacheService = schemaCacheService;
        this.typeMappingRegistry = typeMappingRegistry;
    }

    public TestConnectionResult test(Long id) {
        DataSourceEntity entity = dataSourceService.getEntity(id);
        String password = aesGcmCipher.decrypt(entity.getPasswordEnc());
        TestConnectionResult result = jdbcConnector.test(entity, password);
        dataSourceService.markTestResult(id, result.isSuccess());
        return result;
    }

    public List<TableInfo> listTables(Long id) {
        DataSourceEntity entity = dataSourceService.getEntity(id);
        String password = aesGcmCipher.decrypt(entity.getPasswordEnc());
        try (Connection connection = jdbcConnector.openConnection(entity, password)) {
            return jdbcConnector.listTables(connection, entity);
        } catch (BizException e) {
            throw e;
        } catch (Exception e) {
            throw connectionFailure(entity, e);
        }
    }

    public List<ColumnInfo> listColumns(Long id, String table) {
        return listColumns(id, table, true);
    }

    /** 资产表刷新用：跳过 schema 缓存，强制回源读取最新字段与注释。 */
    public List<ColumnInfo> listColumnsFresh(Long id, String table) {
        return listColumns(id, table, false);
    }

    private List<ColumnInfo> listColumns(Long id, String table, boolean useCache) {
        String safeTable = jdbcConnector.validateTableName(table);
        DataSourceEntity entity = dataSourceService.getEntity(id);
        List<ColumnInfo> cached = useCache ? schemaCacheService.get(id, safeTable) : null;
        if (cached != null) {
            return normalizeColumns(entity, cached);
        }
        String password = aesGcmCipher.decrypt(entity.getPasswordEnc());
        try (Connection connection = jdbcConnector.openConnection(entity, password)) {
            List<ColumnInfo> columns = jdbcConnector.listColumns(connection, entity, safeTable);
            // 缓存保留源库原始类型，归一化只在响应层做，避免方言信息丢失。
            schemaCacheService.put(id, entity.getDefaultDb(), safeTable, columns);
            return normalizeColumns(entity, columns);
        } catch (BizException e) {
            throw e;
        } catch (Exception e) {
            throw connectionFailure(entity, e);
        }
    }

    private List<ColumnInfo> normalizeColumns(DataSourceEntity entity, List<ColumnInfo> columns) {
        List<ColumnInfo> result = new ArrayList<>(columns.size());
        for (ColumnInfo column : columns) {
            String raw = column.getSourceType() != null ? column.getSourceType() : column.getType();
            String doris = typeMappingRegistry.normalize(entity.getType(), raw).getDorisType();
            result.add(new ColumnInfo(column.getName(), doris, raw, column.getComment()));
        }
        return result;
    }

    private BizException connectionFailure(DataSourceEntity entity, Exception e) {
        String errorType = ConnectionErrorClassifier.classify(e);
        String message = ConnectionErrorClassifier.messageOf(errorType, e);
        log.info("读取数据源元数据失败 id={}, type={}, errorType={}, msg={}",
                entity.getId(), entity.getType(), errorType, e.getMessage());
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("success", false);
        data.put("errorType", errorType);
        data.put("message", message);
        return new BizException(ErrorCode.CONNECTION_FAILED, message, data);
    }
}
