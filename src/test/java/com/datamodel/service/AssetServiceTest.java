package com.datamodel.service;

import com.datamodel.common.BizException;
import com.datamodel.domain.AssetCatalogEntity;
import com.datamodel.domain.AssetFieldEntity;
import com.datamodel.domain.AssetTableEntity;
import com.datamodel.dto.AssetCatalogCreateRequest;
import com.datamodel.dto.ColumnInfo;
import com.datamodel.mapper.AssetCatalogMapper;
import com.datamodel.mapper.AssetFieldMapper;
import com.datamodel.mapper.AssetTableMapper;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AssetServiceTest {

    private final AssetCatalogMapper catalogMapper = mock(AssetCatalogMapper.class);
    private final AssetTableMapper tableMapper = mock(AssetTableMapper.class);
    private final AssetFieldMapper fieldMapper = mock(AssetFieldMapper.class);
    private final DataSourceService dataSourceService = mock(DataSourceService.class);
    private final DataSourceInspectService inspectService = mock(DataSourceInspectService.class);
    private final AssetService service = new AssetService(catalogMapper, tableMapper, fieldMapper,
            dataSourceService, inspectService);

    @Test
    void catalogNameIsRequired() {
        AssetCatalogCreateRequest request = new AssetCatalogCreateRequest();
        request.setName("   ");
        BizException error = assertThrows(BizException.class,
                () -> service.createCatalog(request));
        assertEquals(4000, error.getErrorCode().getCode());
    }

    @Test
    void duplicateCatalogNameUnderSameParentIsConflict() {
        AssetCatalogCreateRequest request = new AssetCatalogCreateRequest();
        request.setName("销售域");
        when(catalogMapper.selectCount(any())).thenReturn(1L);

        BizException error = assertThrows(BizException.class,
                () -> service.createCatalog(request));
        assertEquals(4003, error.getErrorCode().getCode());
        verify(catalogMapper, never()).insert(any(AssetCatalogEntity.class));
    }

    @Test
    void updateFieldNullCommentRestoresSourceComment() {
        AssetFieldEntity field = new AssetFieldEntity();
        field.setId(3L);
        field.setAssetTableId(5L);
        field.setColumnName("amount");
        field.setSourceComment("金额");
        field.setDisplayComment("自定义");
        when(fieldMapper.selectById(3L)).thenReturn(field);

        var request = new com.datamodel.dto.AssetFieldUpdateRequest();
        request.setComment(null);
        var vo = service.updateField(3L, request);

        assertEquals("金额", vo.getComment());
        assertNull(field.getDisplayComment());
        verify(fieldMapper).updateById(argThat((AssetFieldEntity f) ->
                f.getId().equals(3L) && f.getDisplayComment() == null));
    }

    @Test
    void refreshKeepsDisplayCommentAndDropsRemovedColumns() {
        AssetTableEntity table = new AssetTableEntity();
        table.setId(5L);
        table.setCatalogId(1L);
        table.setDataSourceId(9L);
        table.setSourceTable("orders");
        when(tableMapper.selectById(5L)).thenReturn(table);
        when(inspectService.listColumnsFresh(9L, "orders")).thenReturn(Arrays.asList(
                new ColumnInfo("id", "BIGINT", "bigint", "主键"),
                new ColumnInfo("amount", "DECIMAL", "decimal(10,2)", "金额"),
                new ColumnInfo("new_col", "STRING", "varchar", null)));

        AssetFieldEntity id = new AssetFieldEntity();
        id.setId(11L);
        id.setAssetTableId(5L);
        id.setColumnName("id");
        id.setSourceComment("旧主键");
        id.setDisplayComment("编号");
        id.setSortOrder(0);
        AssetFieldEntity amount = new AssetFieldEntity();
        amount.setId(13L);
        amount.setAssetTableId(5L);
        amount.setColumnName("amount");
        amount.setSortOrder(1);
        AssetFieldEntity removed = new AssetFieldEntity();
        removed.setId(12L);
        removed.setAssetTableId(5L);
        removed.setColumnName("old_col");
        when(fieldMapper.selectList(any())).thenReturn(Arrays.asList(id, amount, removed));

        service.refreshTable(5L);

        verify(fieldMapper).updateById(argThat((AssetFieldEntity f) ->
                "id".equals(f.getColumnName())
                        && "编号".equals(f.getDisplayComment())
                        && "主键".equals(f.getSourceComment())));
        verify(fieldMapper).updateById(argThat((AssetFieldEntity f) ->
                "amount".equals(f.getColumnName())));
        verify(fieldMapper).insert(argThat((AssetFieldEntity f) ->
                "new_col".equals(f.getColumnName()) && f.getDisplayComment() == null));
        verify(fieldMapper).deleteBatchIds(argThat((List<Long> ids) -> ids.contains(12L)));
        verify(fieldMapper, never()).insert(argThat((AssetFieldEntity f) ->
                "id".equals(f.getColumnName())));
        verify(tableMapper).updateById(table);
    }

    @Test
    void fieldVoFallsBackToSourceComment() {
        var vo = com.datamodel.dto.AssetFieldVO.of(1L, "id", "BIGINT", "bigint", "主键", " ");
        assertEquals("主键", vo.getComment());
        var custom = com.datamodel.dto.AssetFieldVO.of(1L, "id", "BIGINT", "bigint", "主键", "编号");
        assertEquals("编号", custom.getComment());
    }
}
