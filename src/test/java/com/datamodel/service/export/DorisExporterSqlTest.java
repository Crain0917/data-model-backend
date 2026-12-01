package com.datamodel.service.export;

import com.datamodel.common.BizException;
import com.datamodel.config.DorisProperties;
import com.datamodel.config.ExportProperties;
import com.datamodel.service.doris.DorisClient;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DorisExporterSqlTest {

    private DorisExporter exporter;
    private ExportProperties properties;

    @BeforeEach
    void setUp() {
        DorisProperties doris = new DorisProperties();
        doris.setSchema("data_model");
        properties = new ExportProperties();
        properties.getS3().setEndpoint("http://10.0.0.1:19001");
        properties.getS3().setAccessKey("admin");
        properties.getS3().setSecretKey("secret");
        properties.getS3().setBucket("datamodel");
        properties.getS3().setRegion("us-east-1");
        properties.setMaxFileSizeBytes(1024);
        exporter = new DorisExporter(new DorisClient(doris, new ObjectMapper()), doris, properties);
    }

    @Test
    void buildsExportTableWithS3AndUniquePrefix() {
        String sql = exporter.buildExportSql("t_order", "export/1/t_order/20260101-01:02:03/9/",
                "parquet", "dmexport_9");
        assertTrue(sql.startsWith("EXPORT TABLE `data_model`.`t_order` TO "
                + "\"s3://datamodel/export/1/t_order/20260101-01:02:03/9/\""));
        assertTrue(sql.contains("\"format\"=\"parquet\""));
        assertTrue(sql.contains("\"label\"=\"dmexport_9\""));
        assertTrue(sql.contains("WITH S3("));
        assertTrue(sql.contains("\"AWS_ENDPOINT\"=\"http://10.0.0.1:19001\""));
        assertTrue(sql.contains("\"AWS_BUCKET\"=\"datamodel\""));
        assertFalse(sql.toUpperCase().contains("OUTFILE"));
        assertFalse(sql.contains("delete_existing_files"));
        // Doris 要求 max_file_size >= 5MB
        assertTrue(sql.contains("\"max_file_size\"=\"5242880\""));
    }

    @Test
    void qualifiedTableKeepsItsDatabase() {
        String sql = exporter.buildExportSql("doris_demo.t_order", "export/9/t/1/", "csv", "dmexport_9");
        assertTrue(sql.startsWith("EXPORT TABLE `doris_demo`.`t_order` TO "), sql);
        assertFalse(sql.contains("`data_model`.`doris_demo`"), sql);
    }

    @Test
    void csvFormatsCarrySeparators() {
        String sql = exporter.buildExportSql("t1", "export/1/t1/x/2/", "csv_with_names", "dmexport_2");
        assertTrue(sql.contains("\"column_separator\"=\",\""));
        assertTrue(sql.contains("\"line_delimiter\"=\"\\n\""));

        String parquet = exporter.buildExportSql("t1", "export/1/t1/x/2/", "parquet", "dmexport_3");
        assertFalse(parquet.contains("column_separator"));
        assertFalse(parquet.contains("line_delimiter"));
    }

    @Test
    void customCsvSeparatorIsUsedAndOthersIgnored() {
        String pipe = exporter.buildExportSql("t1", "export/1/t1/x/2/", "csv", "dmexport_2", "|");
        assertTrue(pipe.contains("\"column_separator\"=\"|\""), pipe);

        String tab = exporter.buildExportSql("t1", "export/1/t1/x/2/", "csv_with_names",
                "dmexport_2", "\\t");
        assertTrue(tab.contains("\"column_separator\"=\"\\t\""), tab);

        String parquet = exporter.buildExportSql("t1", "export/1/t1/x/2/", "parquet",
                "dmexport_2", "|");
        assertFalse(parquet.contains("column_separator"), parquet);
    }

    @Test
    void separatorNormalizationValidatesLengthAndNewlines() {
        assertEquals(",", DorisExporter.normalizeSeparator("csv", null));
        assertEquals(",", DorisExporter.normalizeSeparator("csv", ""));
        assertEquals("|", DorisExporter.normalizeSeparator("csv", "|"));
        assertEquals("\t", DorisExporter.normalizeSeparator("csv", "\\t"));
        assertNull(DorisExporter.normalizeSeparator("parquet", "|"));
        assertThrows(BizException.class, () -> DorisExporter.normalizeSeparator("csv", "123456789"));
        assertThrows(BizException.class, () -> DorisExporter.normalizeSeparator("csv", "a\nb"));
    }

    @Test
    void maskedSqlNeverLeaksSecrets() {
        String sql = exporter.buildMaskedExportSql("t1", "export/1/t1/x/2/", "csv", "dmexport_2", "|");
        assertTrue(sql.contains("\"AWS_ACCESS_KEY\"=\"******\""), sql);
        assertTrue(sql.contains("\"AWS_SECRET_KEY\"=\"******\""), sql);
        assertTrue(sql.contains("\"AWS_ENDPOINT\"=\"http://10.0.0.1:19001\""), sql);
        assertTrue(sql.contains("\"column_separator\"=\"|\""), sql);
        assertFalse(sql.contains("secret"), sql);
    }

    @Test
    void supportsExactlyFiveFormats() {
        assertTrue(DorisExporter.isSupportedFormat("csv"));
        assertTrue(DorisExporter.isSupportedFormat("csv_with_names"));
        assertTrue(DorisExporter.isSupportedFormat("csv_with_names_and_types"));
        assertTrue(DorisExporter.isSupportedFormat("parquet"));
        assertTrue(DorisExporter.isSupportedFormat("orc"));
        assertFalse(DorisExporter.isSupportedFormat("json"));
        assertFalse(DorisExporter.isSupportedFormat("avro"));
    }
}
