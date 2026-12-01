package com.datamodel.service;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.datamodel.common.BizException;
import com.datamodel.common.ErrorCode;
import com.datamodel.domain.AssetCatalogEntity;
import com.datamodel.domain.AssetFieldEntity;
import com.datamodel.domain.AssetTableEntity;
import com.datamodel.domain.DataSourceEntity;
import com.datamodel.dto.AssetCatalogCreateRequest;
import com.datamodel.dto.AssetCatalogVO;
import com.datamodel.dto.AssetFieldUpdateRequest;
import com.datamodel.dto.AssetFieldVO;
import com.datamodel.dto.AssetTableCreateRequest;
import com.datamodel.dto.AssetTableDetailVO;
import com.datamodel.dto.AssetTableNodeVO;
import com.datamodel.dto.AssetTableUpdateRequest;
import com.datamodel.dto.AssetTableVO;
import com.datamodel.dto.AssetTreeNodeVO;
import com.datamodel.dto.ColumnInfo;
import com.datamodel.mapper.AssetCatalogMapper;
import com.datamodel.mapper.AssetFieldMapper;
import com.datamodel.mapper.AssetTableMapper;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.StringUtils;

import java.time.LocalDateTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 数据资产目录：目录树 + 从数据源拖入的表 + 字段展示注释。
 * 源表名与字段名始终保存原值，用户重命名只写 display_name / display_comment。
 */
@Service
public class AssetService {

    private final AssetCatalogMapper catalogMapper;
    private final AssetTableMapper tableMapper;
    private final AssetFieldMapper fieldMapper;
    private final DataSourceService dataSourceService;
    private final DataSourceInspectService inspectService;

    public AssetService(AssetCatalogMapper catalogMapper,
                        AssetTableMapper tableMapper,
                        AssetFieldMapper fieldMapper,
                        DataSourceService dataSourceService,
                        DataSourceInspectService inspectService) {
        this.catalogMapper = catalogMapper;
        this.tableMapper = tableMapper;
        this.fieldMapper = fieldMapper;
        this.dataSourceService = dataSourceService;
        this.inspectService = inspectService;
    }

    // ------------------------------------------------------------------ 目录

    public List<AssetCatalogVO> listCatalogs() {
        List<AssetCatalogEntity> catalogs = catalogMapper.selectList(
                new LambdaQueryWrapper<AssetCatalogEntity>()
                        .orderByAsc(AssetCatalogEntity::getSortOrder)
                        .orderByAsc(AssetCatalogEntity::getId));
        Map<Long, Long> counts = tableCountsByCatalog();
        List<AssetCatalogVO> result = new ArrayList<>(catalogs.size());
        for (AssetCatalogEntity catalog : catalogs) {
            result.add(new AssetCatalogVO(catalog.getId(), catalog.getName(),
                    catalog.getParentId(), counts.getOrDefault(catalog.getId(), 0L)));
        }
        return result;
    }

    @Transactional
    public AssetCatalogVO createCatalog(AssetCatalogCreateRequest request) {
        String name = requireName(request.getName(), 100);
        Long parentId = request.getParentId();
        if (parentId != null && catalogMapper.selectById(parentId) == null) {
            throw new BizException(ErrorCode.NOT_FOUND, "上级目录不存在：" + parentId);
        }
        if (nameExists(name, parentId, null)) {
            throw new BizException(ErrorCode.CONFLICT, "同级目录下已存在同名目录：" + name);
        }
        LocalDateTime now = LocalDateTime.now();
        AssetCatalogEntity entity = new AssetCatalogEntity();
        entity.setName(name);
        entity.setParentId(parentId);
        entity.setSortOrder(nextSortOrder(parentId));
        entity.setCreateTime(now);
        entity.setUpdateTime(now);
        catalogMapper.insert(entity);
        return new AssetCatalogVO(entity.getId(), entity.getName(), entity.getParentId(), 0L);
    }

    @Transactional
    public AssetCatalogVO updateCatalog(Long id, String newName) {
        AssetCatalogEntity entity = requireCatalog(id);
        String name = requireName(newName, 100);
        if (nameExists(name, entity.getParentId(), id)) {
            throw new BizException(ErrorCode.CONFLICT, "同级目录下已存在同名目录：" + name);
        }
        entity.setName(name);
        entity.setUpdateTime(LocalDateTime.now());
        catalogMapper.updateById(entity);
        Long count = tableMapper.selectCount(new LambdaQueryWrapper<AssetTableEntity>()
                .eq(AssetTableEntity::getCatalogId, id));
        return new AssetCatalogVO(entity.getId(), entity.getName(), entity.getParentId(),
                count == null ? 0L : count);
    }

    /** 级联删除本目录及其所有子目录下的资产表与字段。 */
    @Transactional
    public void deleteCatalog(Long id) {
        requireCatalog(id);
        List<AssetCatalogEntity> catalogs = catalogMapper.selectList(null);
        Set<Long> targetIds = new HashSet<>();
        Deque<Long> queue = new ArrayDeque<>();
        queue.add(id);
        targetIds.add(id);
        while (!queue.isEmpty()) {
            Long current = queue.poll();
            for (AssetCatalogEntity catalog : catalogs) {
                if (current.equals(catalog.getParentId()) && targetIds.add(catalog.getId())) {
                    queue.add(catalog.getId());
                }
            }
        }
        List<AssetTableEntity> tables = tableMapper.selectList(
                new LambdaQueryWrapper<AssetTableEntity>()
                        .in(AssetTableEntity::getCatalogId, targetIds));
        if (!tables.isEmpty()) {
            List<Long> tableIds = new ArrayList<>(tables.size());
            for (AssetTableEntity table : tables) {
                tableIds.add(table.getId());
            }
            fieldMapper.delete(new LambdaQueryWrapper<AssetFieldEntity>()
                    .in(AssetFieldEntity::getAssetTableId, tableIds));
            tableMapper.deleteBatchIds(tableIds);
        }
        catalogMapper.deleteBatchIds(targetIds);
    }

    public AssetTreeNodeVO tree() {
        List<AssetCatalogEntity> catalogs = catalogMapper.selectList(
                new LambdaQueryWrapper<AssetCatalogEntity>()
                        .orderByAsc(AssetCatalogEntity::getSortOrder)
                        .orderByAsc(AssetCatalogEntity::getId));
        Map<Long, Long> counts = tableCountsByCatalog();
        Map<Long, AssetTreeNodeVO> nodes = new LinkedHashMap<>();
        for (AssetCatalogEntity catalog : catalogs) {
            AssetTreeNodeVO node = new AssetTreeNodeVO();
            node.setId(catalog.getId());
            node.setName(catalog.getName());
            node.setParentId(catalog.getParentId());
            node.setTableCount(counts.getOrDefault(catalog.getId(), 0L));
            nodes.put(catalog.getId(), node);
        }
        List<AssetTableEntity> tables = tableMapper.selectList(
                new LambdaQueryWrapper<AssetTableEntity>().orderByAsc(AssetTableEntity::getId));
        Map<Long, Long> fieldCounts = fieldCountsByTable();
        Map<Long, String> dsNames = dataSourceNames();
        AssetTreeNodeVO root = new AssetTreeNodeVO();
        for (AssetTreeNodeVO node : nodes.values()) {
            AssetTreeNodeVO parent = node.getParentId() == null ? null : nodes.get(node.getParentId());
            if (parent == null) {
                root.getChildren().add(node);
            } else {
                parent.getChildren().add(node);
            }
        }
        for (AssetTableEntity table : tables) {
            AssetTreeNodeVO node = nodes.get(table.getCatalogId());
            if (node == null) {
                continue;
            }
            AssetTableNodeVO tableNode = new AssetTableNodeVO();
            tableNode.setId(table.getId());
            tableNode.setDisplayName(table.getDisplayName());
            tableNode.setDataSourceId(table.getDataSourceId());
            tableNode.setDataSourceName(dsNames.get(table.getDataSourceId()));
            tableNode.setDbName(table.getDbName());
            tableNode.setSourceTable(table.getSourceTable());
            tableNode.setColumnCount(fieldCounts.getOrDefault(table.getId(), 0L));
            node.getTables().add(tableNode);
        }
        return root;
    }

    // ------------------------------------------------------------------ 资产表

    public List<AssetTableVO> listTables(Long catalogId) {
        LambdaQueryWrapper<AssetTableEntity> wrapper = new LambdaQueryWrapper<>();
        if (catalogId != null) {
            wrapper.eq(AssetTableEntity::getCatalogId, catalogId);
        }
        wrapper.orderByAsc(AssetTableEntity::getId);
        List<AssetTableEntity> tables = tableMapper.selectList(wrapper);
        Map<Long, Long> fieldCounts = fieldCountsByTable();
        Map<Long, String> dsNames = dataSourceNames();
        List<AssetTableVO> result = new ArrayList<>(tables.size());
        for (AssetTableEntity table : tables) {
            result.add(toVO(table, dsNames.get(table.getDataSourceId()),
                    fieldCounts.getOrDefault(table.getId(), 0L)));
        }
        return result;
    }

    @Transactional
    public AssetTableDetailVO createTable(AssetTableCreateRequest request) {
        requireCatalog(request.getCatalogId());
        DataSourceEntity ds;
        try {
            ds = dataSourceService.getEntity(request.getDataSourceId());
        } catch (BizException e) {
            if (e.getErrorCode() == ErrorCode.NOT_FOUND) {
                throw new BizException(ErrorCode.NOT_FOUND,
                        "数据源不存在：" + request.getDataSourceId());
            }
            throw e;
        }
        String tableName = request.getTableName() == null ? "" : request.getTableName().trim();
        if (!StringUtils.hasText(tableName)) {
            throw new BizException(ErrorCode.PARAM_ERROR, "表名不能为空");
        }
        Long exists = tableMapper.selectCount(new LambdaQueryWrapper<AssetTableEntity>()
                .eq(AssetTableEntity::getCatalogId, request.getCatalogId())
                .eq(AssetTableEntity::getDataSourceId, ds.getId())
                .eq(AssetTableEntity::getSourceTable, tableName));
        if (exists != null && exists > 0) {
            throw new BizException(ErrorCode.CONFLICT,
                    "该目录下已存在同一数据源的资产表：" + tableName);
        }
        List<ColumnInfo> columns = inspectService.listColumns(ds.getId(), tableName);

        LocalDateTime now = LocalDateTime.now();
        AssetTableEntity entity = new AssetTableEntity();
        entity.setCatalogId(request.getCatalogId());
        entity.setDataSourceId(ds.getId());
        entity.setDbName(ds.getDefaultDb());
        entity.setSourceTable(tableName);
        entity.setDisplayName(tableName);
        entity.setCreateTime(now);
        entity.setUpdateTime(now);
        try {
            tableMapper.insert(entity);
        } catch (DuplicateKeyException e) {
            throw new BizException(ErrorCode.CONFLICT,
                    "该目录下已存在同一数据源的资产表：" + tableName);
        }
        insertFields(entity.getId(), columns);
        return getTable(entity.getId());
    }

    public AssetTableDetailVO getTable(Long id) {
        AssetTableEntity entity = requireTable(id);
        return detail(entity);
    }

    @Transactional
    public AssetTableDetailVO updateTable(Long id, AssetTableUpdateRequest request) {
        AssetTableEntity entity = requireTable(id);
        if (request.getDisplayName() != null) {
            String displayName = request.getDisplayName().trim();
            if (displayName.isEmpty()) {
                throw new BizException(ErrorCode.PARAM_ERROR, "展示名称不能为空");
            }
            if (displayName.length() > 200) {
                throw new BizException(ErrorCode.PARAM_ERROR, "展示名称不能超过 200 字符");
            }
            entity.setDisplayName(displayName);
        }
        if (request.getCatalogId() != null) {
            requireCatalog(request.getCatalogId());
            if (!request.getCatalogId().equals(entity.getCatalogId())) {
                Long exists = tableMapper.selectCount(new LambdaQueryWrapper<AssetTableEntity>()
                        .eq(AssetTableEntity::getCatalogId, request.getCatalogId())
                        .eq(AssetTableEntity::getDataSourceId, entity.getDataSourceId())
                        .eq(AssetTableEntity::getSourceTable, entity.getSourceTable())
                        .ne(AssetTableEntity::getId, id));
                if (exists != null && exists > 0) {
                    throw new BizException(ErrorCode.CONFLICT,
                            "目标目录下已存在同一数据源的资产表：" + entity.getSourceTable());
                }
                entity.setCatalogId(request.getCatalogId());
            }
        }
        entity.setUpdateTime(LocalDateTime.now());
        tableMapper.updateById(entity);
        return detail(entity);
    }

    @Transactional
    public void deleteTable(Long id) {
        requireTable(id);
        fieldMapper.delete(new LambdaQueryWrapper<AssetFieldEntity>()
                .eq(AssetFieldEntity::getAssetTableId, id));
        tableMapper.deleteById(id);
    }

    @Transactional
    public AssetFieldVO updateField(Long fieldId, AssetFieldUpdateRequest request) {
        AssetFieldEntity field = fieldMapper.selectById(fieldId);
        if (field == null) {
            throw new BizException(ErrorCode.NOT_FOUND, "字段不存在：" + fieldId);
        }
        String comment = request.getComment();
        field.setDisplayComment(StringUtils.hasText(comment) ? comment.trim() : null);
        fieldMapper.updateById(field);
        AssetTableEntity table = tableMapper.selectById(field.getAssetTableId());
        if (table != null) {
            table.setUpdateTime(LocalDateTime.now());
            tableMapper.updateById(table);
        }
        return toFieldVO(field);
    }

    /**
     * 重新读取源表字段：同名字段刷新类型与源注释并保留自定义注释；
     * 新增字段追加，源表已删除的字段移除。
     */
    @Transactional
    public AssetTableDetailVO refreshTable(Long id) {
        AssetTableEntity table = requireTable(id);
        List<ColumnInfo> columns = inspectService.listColumnsFresh(table.getDataSourceId(),
                table.getSourceTable());
        List<AssetFieldEntity> existing = fieldMapper.selectList(
                new LambdaQueryWrapper<AssetFieldEntity>()
                        .eq(AssetFieldEntity::getAssetTableId, id)
                        .orderByAsc(AssetFieldEntity::getSortOrder)
                        .orderByAsc(AssetFieldEntity::getId));
        Map<String, AssetFieldEntity> byName = new HashMap<>();
        for (AssetFieldEntity field : existing) {
            byName.put(field.getColumnName(), field);
        }
        Set<String> kept = new HashSet<>();
        int order = 0;
        for (ColumnInfo column : columns) {
            if (!StringUtils.hasText(column.getName())) {
                continue;
            }
            AssetFieldEntity field = byName.get(column.getName());
            if (field == null) {
                field = new AssetFieldEntity();
                field.setAssetTableId(id);
                field.setColumnName(column.getName());
                field.setDisplayComment(null);
            } else {
                kept.add(column.getName());
            }
            field.setColumnType(column.getType());
            field.setSourceType(column.getSourceType());
            field.setSourceComment(column.getComment());
            field.setSortOrder(order++);
            if (field.getId() == null) {
                fieldMapper.insert(field);
            } else {
                fieldMapper.updateById(field);
            }
        }
        List<Long> removed = new ArrayList<>();
        for (AssetFieldEntity field : existing) {
            if (!kept.contains(field.getColumnName())) {
                removed.add(field.getId());
            }
        }
        if (!removed.isEmpty()) {
            fieldMapper.deleteBatchIds(removed);
        }
        table.setUpdateTime(LocalDateTime.now());
        tableMapper.updateById(table);
        return detail(table);
    }

    // ------------------------------------------------------------------ 内部

    private AssetTableDetailVO detail(AssetTableEntity entity) {
        List<AssetFieldEntity> fields = fieldMapper.selectList(
                new LambdaQueryWrapper<AssetFieldEntity>()
                        .eq(AssetFieldEntity::getAssetTableId, entity.getId())
                        .orderByAsc(AssetFieldEntity::getSortOrder)
                        .orderByAsc(AssetFieldEntity::getId));
        String dsName = dataSourceName(entity.getDataSourceId());
        AssetTableDetailVO vo = new AssetTableDetailVO();
        fillTableVO(vo, entity, dsName, fields.size());
        for (AssetFieldEntity field : fields) {
            vo.getFields().add(toFieldVO(field));
        }
        return vo;
    }

    private void insertFields(Long assetTableId, List<ColumnInfo> columns) {
        int order = 0;
        for (ColumnInfo column : columns) {
            if (!StringUtils.hasText(column.getName())) {
                continue;
            }
            AssetFieldEntity field = new AssetFieldEntity();
            field.setAssetTableId(assetTableId);
            field.setColumnName(column.getName());
            field.setColumnType(column.getType());
            field.setSourceType(column.getSourceType());
            field.setSourceComment(column.getComment());
            field.setDisplayComment(null);
            field.setSortOrder(order++);
            fieldMapper.insert(field);
        }
    }

    private AssetTableVO toVO(AssetTableEntity entity, String dataSourceName, long columnCount) {
        AssetTableVO vo = new AssetTableVO();
        fillTableVO(vo, entity, dataSourceName, columnCount);
        return vo;
    }

    private void fillTableVO(AssetTableVO vo, AssetTableEntity entity, String dataSourceName,
                             long columnCount) {
        vo.setId(entity.getId());
        vo.setCatalogId(entity.getCatalogId());
        vo.setDisplayName(entity.getDisplayName());
        vo.setDataSourceId(entity.getDataSourceId());
        vo.setDataSourceName(dataSourceName);
        vo.setDbName(entity.getDbName());
        vo.setSourceTable(entity.getSourceTable());
        vo.setColumnCount(columnCount);
        vo.setUpdateTime(entity.getUpdateTime());
    }

    private static AssetFieldVO toFieldVO(AssetFieldEntity field) {
        return AssetFieldVO.of(field.getId(), field.getColumnName(), field.getColumnType(),
                field.getSourceType(), field.getSourceComment(), field.getDisplayComment());
    }

    private AssetCatalogEntity requireCatalog(Long id) {
        if (id == null) {
            throw new BizException(ErrorCode.PARAM_ERROR, "目录 ID 不能为空");
        }
        AssetCatalogEntity entity = catalogMapper.selectById(id);
        if (entity == null) {
            throw new BizException(ErrorCode.NOT_FOUND, "目录不存在：" + id);
        }
        return entity;
    }

    private AssetTableEntity requireTable(Long id) {
        if (id == null) {
            throw new BizException(ErrorCode.PARAM_ERROR, "资产表 ID 不能为空");
        }
        AssetTableEntity entity = tableMapper.selectById(id);
        if (entity == null) {
            throw new BizException(ErrorCode.NOT_FOUND, "资产表不存在：" + id);
        }
        return entity;
    }

    private static String requireName(String raw, int maxLength) {
        String name = raw == null ? "" : raw.trim();
        if (name.isEmpty()) {
            throw new BizException(ErrorCode.PARAM_ERROR, "目录名称不能为空");
        }
        if (name.length() > maxLength) {
            throw new BizException(ErrorCode.PARAM_ERROR,
                    "目录名称不能超过 " + maxLength + " 字符");
        }
        return name;
    }

    private boolean nameExists(String name, Long parentId, Long excludeId) {
        LambdaQueryWrapper<AssetCatalogEntity> wrapper = new LambdaQueryWrapper<>();
        wrapper.eq(AssetCatalogEntity::getName, name);
        if (parentId == null) {
            wrapper.isNull(AssetCatalogEntity::getParentId);
        } else {
            wrapper.eq(AssetCatalogEntity::getParentId, parentId);
        }
        if (excludeId != null) {
            wrapper.ne(AssetCatalogEntity::getId, excludeId);
        }
        Long count = catalogMapper.selectCount(wrapper);
        return count != null && count > 0;
    }

    private int nextSortOrder(Long parentId) {
        LambdaQueryWrapper<AssetCatalogEntity> wrapper = new LambdaQueryWrapper<>();
        if (parentId == null) {
            wrapper.isNull(AssetCatalogEntity::getParentId);
        } else {
            wrapper.eq(AssetCatalogEntity::getParentId, parentId);
        }
        wrapper.orderByDesc(AssetCatalogEntity::getSortOrder).last("LIMIT 1");
        AssetCatalogEntity last = catalogMapper.selectOne(wrapper);
        return last == null || last.getSortOrder() == null ? 0 : last.getSortOrder() + 1;
    }

    private Map<Long, Long> tableCountsByCatalog() {
        List<AssetTableEntity> tables = tableMapper.selectList(null);
        Map<Long, Long> counts = new HashMap<>();
        for (AssetTableEntity table : tables) {
            counts.merge(table.getCatalogId(), 1L, Long::sum);
        }
        return counts;
    }

    private Map<Long, Long> fieldCountsByTable() {
        List<AssetFieldEntity> fields = fieldMapper.selectList(null);
        Map<Long, Long> counts = new HashMap<>();
        for (AssetFieldEntity field : fields) {
            counts.merge(field.getAssetTableId(), 1L, Long::sum);
        }
        return counts;
    }

    private Map<Long, String> dataSourceNames() {
        Map<Long, String> names = new HashMap<>();
        for (AssetTableEntity table : tableMapper.selectList(null)) {
            Long dsId = table.getDataSourceId();
            if (dsId != null && !names.containsKey(dsId)) {
                names.put(dsId, dataSourceName(dsId));
            }
        }
        return names;
    }

    private String dataSourceName(Long dataSourceId) {
        if (dataSourceId == null) {
            return null;
        }
        try {
            DataSourceEntity ds = dataSourceService.getEntity(dataSourceId);
            return ds == null ? null : ds.getName();
        } catch (RuntimeException e) {
            return null;
        }
    }
}
