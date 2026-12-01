package com.datamodel.controller;

import com.datamodel.common.ApiResponse;
import com.datamodel.dto.AssetCatalogCreateRequest;
import com.datamodel.dto.AssetCatalogUpdateRequest;
import com.datamodel.dto.AssetCatalogVO;
import com.datamodel.dto.AssetFieldUpdateRequest;
import com.datamodel.dto.AssetFieldVO;
import com.datamodel.dto.AssetTableCreateRequest;
import com.datamodel.dto.AssetTableDetailVO;
import com.datamodel.dto.AssetTableUpdateRequest;
import com.datamodel.dto.AssetTableVO;
import com.datamodel.dto.AssetTreeNodeVO;
import com.datamodel.service.AssetService;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/asset")
public class AssetController {

    private final AssetService assetService;

    public AssetController(AssetService assetService) {
        this.assetService = assetService;
    }

    @GetMapping("/catalogs")
    public ApiResponse<List<AssetCatalogVO>> catalogs() {
        return ApiResponse.ok(assetService.listCatalogs());
    }

    @PostMapping("/catalogs")
    public ApiResponse<AssetCatalogVO> createCatalog(
            @Valid @RequestBody AssetCatalogCreateRequest request) {
        return ApiResponse.ok(assetService.createCatalog(request));
    }

    @PutMapping("/catalogs/{id}")
    public ApiResponse<AssetCatalogVO> updateCatalog(@PathVariable Long id,
                                                     @Valid @RequestBody AssetCatalogUpdateRequest request) {
        return ApiResponse.ok(assetService.updateCatalog(id, request.getName()));
    }

    @DeleteMapping("/catalogs/{id}")
    public ApiResponse<Void> deleteCatalog(@PathVariable Long id) {
        assetService.deleteCatalog(id);
        return ApiResponse.ok();
    }

    @GetMapping("/tables")
    public ApiResponse<List<AssetTableVO>> tables(
            @RequestParam(value = "catalogId", required = false) Long catalogId) {
        return ApiResponse.ok(assetService.listTables(catalogId));
    }

    @PostMapping("/tables")
    public ApiResponse<AssetTableDetailVO> createTable(
            @Valid @RequestBody AssetTableCreateRequest request) {
        return ApiResponse.ok(assetService.createTable(request));
    }

    @GetMapping("/tables/{id}")
    public ApiResponse<AssetTableDetailVO> table(@PathVariable Long id) {
        return ApiResponse.ok(assetService.getTable(id));
    }

    @PutMapping("/tables/{id}")
    public ApiResponse<AssetTableDetailVO> updateTable(@PathVariable Long id,
                                                       @Valid @RequestBody AssetTableUpdateRequest request) {
        return ApiResponse.ok(assetService.updateTable(id, request));
    }

    @DeleteMapping("/tables/{id}")
    public ApiResponse<Void> deleteTable(@PathVariable Long id) {
        assetService.deleteTable(id);
        return ApiResponse.ok();
    }

    @PostMapping("/tables/{id}/refresh")
    public ApiResponse<AssetTableDetailVO> refreshTable(@PathVariable Long id) {
        return ApiResponse.ok(assetService.refreshTable(id));
    }

    @PutMapping("/fields/{id}")
    public ApiResponse<AssetFieldVO> updateField(@PathVariable Long id,
                                                 @Valid @RequestBody AssetFieldUpdateRequest request) {
        return ApiResponse.ok(assetService.updateField(id, request));
    }

    @GetMapping("/tree")
    public ApiResponse<AssetTreeNodeVO> tree() {
        return ApiResponse.ok(assetService.tree());
    }
}
