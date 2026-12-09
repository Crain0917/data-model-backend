package com.datamodel.sql;

import com.datamodel.common.BizException;
import com.datamodel.common.ErrorCode;
import com.datamodel.domain.DataSourceEntity;
import com.datamodel.service.DataSourceService;
import com.datamodel.service.doris.DorisNameSanitizer;
import com.datamodel.service.doris.DorisVersionService;
import com.datamodel.service.doris.SourceTableNameService;
import com.datamodel.service.doris.TypeMappingRegistry;
import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 节点 SQL 唯一生成方：预览、执行、日志共用。
 * 生成的 SELECT 不含 CREATE/INSERT 包装，由执行层决定如何物化。
 */
@Component
public class SqlBuilderFactory {

    private static final int MAX_DEPTH = 24;

    private final DorisNameSanitizer nameSanitizer;
    private final SourceTableNameService sourceTableNameService;
    private final TypeMappingRegistry typeMappingRegistry;
    private final DataSourceService dataSourceService;
    private final DorisVersionService dorisVersionService;
    /** 数据源方言缓存：类型归一化按数据源只解析一次。 */
    private final Map<Long, String> dialectCache = new ConcurrentHashMap<>();

    public SqlBuilderFactory(DorisNameSanitizer nameSanitizer) {
        this(nameSanitizer, null, new TypeMappingRegistry(), null, null);
    }

    public SqlBuilderFactory(DorisNameSanitizer nameSanitizer,
                             SourceTableNameService sourceTableNameService) {
        this(nameSanitizer, sourceTableNameService, new TypeMappingRegistry(), null, null);
    }

    public SqlBuilderFactory(DorisNameSanitizer nameSanitizer,
                             SourceTableNameService sourceTableNameService,
                             TypeMappingRegistry typeMappingRegistry,
                             DataSourceService dataSourceService) {
        this(nameSanitizer, sourceTableNameService, typeMappingRegistry, dataSourceService, null);
    }

    @Autowired
    public SqlBuilderFactory(DorisNameSanitizer nameSanitizer,
                             SourceTableNameService sourceTableNameService,
                             TypeMappingRegistry typeMappingRegistry,
                             DataSourceService dataSourceService,
                             DorisVersionService dorisVersionService) {
        this.nameSanitizer = nameSanitizer;
        this.sourceTableNameService = sourceTableNameService;
        this.typeMappingRegistry = typeMappingRegistry;
        this.dataSourceService = dataSourceService;
        this.dorisVersionService = dorisVersionService;
    }

    /** 2.1.x 等旧版本 Doris 走通用 SQL 写法；无版本信息时保持 4.x 原路径。 */
    private boolean legacyDoris() {
        return dorisVersionService != null && dorisVersionService.isBefore4();
    }

    /** 按数据源方言归一化字段类型；拿不到数据源时按 Doris 规则兜底。 */
    private String dorisType(Long dataSourceId, String rawType) {
        return typeMappingRegistry.normalize(dialectOf(dataSourceId), rawType).getDorisType();
    }

    private String dialectOf(Long dataSourceId) {
        if (dataSourceId == null || dataSourceService == null) {
            return null;
        }
        String cached = dialectCache.get(dataSourceId);
        if (cached != null) {
            return cached.isEmpty() ? null : cached;
        }
        String dialect = "";
        try {
            DataSourceEntity ds = dataSourceService.getEntity(dataSourceId);
            if (ds != null && ds.getType() != null) {
                dialect = ds.getType().trim().toUpperCase(Locale.ROOT);
            }
        } catch (RuntimeException e) {
            dialect = "";
        }
        dialectCache.put(dataSourceId, dialect);
        return dialect.isEmpty() ? null : dialect;
    }

    /** 输出元数据统一入口：任何来源的类型都先归一化为 Doris 合法类型。 */
    private OutputColumn column(String name, String rawType) {
        return new OutputColumn(name, typeMappingRegistry.normalize(null, rawType).getDorisType());
    }

    private OutputColumn column(String name, String rawType, String comment) {
        return new OutputColumn(name, typeMappingRegistry.normalize(null, rawType).getDorisType(),
                comment);
    }

    /**
     * 输出列 comment 解析：行内 comment 优先，其次同名上游列的历史注释，最后物理名。
     * 物理名与上游字段不同（已重命名）时仍沿用上游注释，保证中文展示名跟着字段走。
     */
    private static String resolveComment(JsonNode row, OutputColumn upstream, String outputName) {
        return resolveComment(row == null ? null : row.path("comment").asText(null),
                upstream, outputName);
    }

    private static String resolveComment(String rowComment, OutputColumn upstream,
                                         String outputName) {
        if (rowComment != null && !rowComment.trim().isEmpty()) {
            return rowComment.trim();
        }
        if (upstream != null && upstream.getComment() != null
                && !upstream.getComment().trim().isEmpty()) {
            return upstream.getComment();
        }
        return outputName;
    }

    public SqlBuildResult build(JsonNode dagJson, long flowId, String targetNodeId) {
        Dag dag = Dag.parse(dagJson);
        DagNode target = dag.node(targetNodeId);
        if (target == null) {
            throw new BizException(ErrorCode.DAG_INVALID, "节点不存在：" + targetNodeId,
                    java.util.Collections.singletonMap("nodeId", targetNodeId));
        }
        Set<String> missing = new LinkedHashSet<>();
        SqlBuildResult result = buildNode(target, dag, flowId, missing);
        result.setNodeId(target.id());
        result.setNodeType(target.type());
        result.setUpstreamMissing(new ArrayList<>(missing));
        result.setOutputColumns(outputColumns(target, dag, flowId, missing, 0));
        return result;
    }

    private SqlBuildResult buildNode(DagNode node, Dag dag, long flowId, Set<String> missing) {
        String type = node.type();
        switch (type) {
            case "source":
                return buildSource(node, dag, flowId, missing);
            case "filter":
                return buildFilter(node, dag, flowId, missing);
            case "groupby":
                return buildGroupBy(node, dag, flowId, missing);
            case "join":
                return buildJoin(node, dag, flowId, missing);
            case "union":
                return buildUnion(node, dag, flowId, missing);
            case "convert":
                return buildConvert(node, dag, flowId, missing);
            case "calculator":
                return buildCalculator(node, dag, flowId, missing);
            case "formula":
                return buildFormula(node, dag, flowId, missing);
            case "replace_null":
                return buildReplaceNull(node, dag, flowId, missing);
            case "sort_rows":
                return buildSortRows(node, dag, flowId, missing);
            case "split_fields":
                return buildSplitFields(node, dag, flowId, missing);
            case "split_fields_to_rows":
                return buildSplitFieldsToRows(node, dag, flowId, missing);
            case "value_mapper":
                return buildValueMapper(node, dag, flowId, missing);
            case "unique_rows":
                return buildUniqueRows(node, dag, flowId, missing);
            case "columns_to_rows":
                return buildColumnsToRows(node, dag, flowId, missing);
            case "replace_in_string":
                return buildReplaceInString(node, dag, flowId, missing);
            case "rows_to_columns":
                return buildRowsToColumns(node, dag, flowId, missing);
            case "llm":
                return buildLlm(node, dag, flowId, missing);
            case "sink":
                return buildSink(node);
            default:
                throw new BizException(ErrorCode.DAG_INVALID, "暂不支持的节点类型：" + type,
                        java.util.Collections.singletonMap("nodeId", node.id()));
        }
    }

    private SqlBuildResult buildSource(DagNode node, Dag dag, long flowId, Set<String> missing) {
        SqlBuildResult r = new SqlBuildResult();
        DirectSource direct = directSource(node);
        if (direct != null) {
            String sql = "-- 同一 Doris 集群，直接查询 " + direct.label + "，无需同步\n" + direct.select;
            r.setSql(sql);
            r.setDisplaySql(sql);
            return r;
        }
        String table = sourceTable(node, flowId);
        String sql = table == null
                ? "-- 数据源副本表未配置：请选择数据源与表"
                : "-- 数据源副本表 " + table;
        r.setSql(sql);
        r.setDisplaySql(sql);
        return r;
    }

    /**
     * 同一 Doris 集群的源表不需要同步副本，直接生成带字段与过滤条件的子查询；
     * 其他情况（非 Doris、跨集群、无默认库）返回 null，走原有副本表逻辑。
     */
    private DirectSource directSource(DagNode node) {
        if (dataSourceService == null) {
            return null;
        }
        Long dsId = node.longValue("dataSourceId");
        String table = node.text("tableName", null);
        if (dsId == null || table == null || table.trim().isEmpty()) {
            return null;
        }
        if (!dataSourceService.isSameDorisCluster(dsId)) {
            return null;
        }
        DataSourceEntity ds;
        try {
            ds = dataSourceService.getEntity(dsId);
        } catch (RuntimeException e) {
            return null;
        }
        if (ds == null || ds.getDefaultDb() == null || ds.getDefaultDb().trim().isEmpty()) {
            return null;
        }
        String db = ds.getDefaultDb().trim();
        String sourceTable = table.trim();
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;
        StringBuilder select = new StringBuilder("SELECT ");
        List<String> fields = node.selectedFieldNames();
        if (fields.isEmpty()) {
            select.append('*');
        } else {
            for (int i = 0; i < fields.size(); i++) {
                if (i > 0) {
                    select.append(", ");
                }
                select.append(Identifiers.quote(Identifiers.requireField(fields.get(i)), q));
            }
        }
        select.append(" FROM ").append(Identifiers.quote(db, q))
                .append('.').append(Identifiers.quote(sourceTable, q));
        ConditionCompiler.Compiled where = ConditionCompiler.compileSource(
                node.sourceFilters(), null, q, false);
        if (!where.getExpr().isEmpty()) {
            select.append(" WHERE ").append(where.getExpr());
        }
        return new DirectSource(db + "." + sourceTable, select.toString());
    }

    private static final class DirectSource {
        final String label;
        final String select;

        DirectSource(String label, String select) {
            this.label = label;
            this.select = select;
        }
    }

    private SqlBuildResult buildSink(DagNode node) {
        SqlBuildResult r = new SqlBuildResult();
        String table = node.text("tableName", null);
        String type = node.text("targetType", "DORIS").trim().toUpperCase(Locale.ROOT);
        String mode = node.text("writeMode", "APPEND").trim().toUpperCase(Locale.ROOT);
        String how = "DORIS".equals(type) ? "Stream Load（Doris）" : "JDBC 批插（" + type + "）";
        String sql = table == null || table.trim().isEmpty()
                ? "-- Sink 节点尚未配置目标表"
                : "-- Sink → " + type + ":" + table.trim() + "，writeMode=" + mode
                        + "，将执行 " + how + "；预览不写入";
        r.setSql(sql);
        r.setDisplaySql(sql);
        return r;
    }

    /**
     * 大模型节点没有直接可执行的 SQL：返回「说明 + 注释草案」，
     * 真实执行由大模型算子服务按 __dm_rowid 分批调用后物化。
     */
    private SqlBuildResult buildLlm(DagNode node, Dag dag, long flowId, Set<String> missing) {
        DagNode up = dag.firstUpstream(node.id());
        String upTable = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
        if (up == null) {
            missing.add(node.id() + ":no-upstream");
        }
        String endpoint = node.config().path("endpoint").asText("").trim();
        String model = node.config().path("model").asText("").trim();
        String output = node.config().path("outputField").asText("").trim();
        List<String> inputFields = new ArrayList<>();
        JsonNode inputs = node.config().get("inputFields");
        if (inputs != null && inputs.isArray()) {
            for (JsonNode input : inputs) {
                String field = input.asText("").trim();
                if (!field.isEmpty()) {
                    inputFields.add(field);
                }
            }
        }
        String unknown = node.config().path("unknownValue").asText("未知");
        String mapTable = nameSanitizer.llmMapTable(flowId, node.id());
        StringBuilder sql = new StringBuilder();
        sql.append("-- 大模型节点：通过调用模型生成新列，无可执行 SQL\n");
        sql.append("-- endpoint=").append(endpoint.isEmpty() ? "<未配置>" : endpoint)
                .append("，model=").append(model.isEmpty() ? "<未配置>" : model)
                .append("，输入字段=").append(inputFields.isEmpty() ? "<未选择>" : String.join(", ", inputFields))
                .append("，新字段=").append(output.isEmpty() ? "<未配置>" : output + " STRING")
                .append('\n');
        sql.append("-- 最终物化 SQL 形如（注释草案，不可执行）：\n");
        sql.append("-- SELECT s.*, COALESCE(m.`dm_value`, '")
                .append(unknown.replace("'", "''"))
                .append("') AS `").append(output.isEmpty() ? "<新字段>" : output).append("`\n");
        sql.append("-- FROM ").append(upTable).append(" s\n");
        sql.append("-- LEFT JOIN ").append(mapTable)
                .append(" m ON s.`__dm_rowid` = m.`dm_vid`");
        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql.toString());
        r.setDisplaySql(sql.toString());
        return r;
    }

    private SqlBuildResult buildFilter(DagNode node, Dag dag, long flowId, Set<String> missing) {
        DagNode up = dag.firstUpstream(node.id());
        String upTable = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
        if (up == null) {
            missing.add(node.id() + ":no-upstream");
        }
        String alias = Identifiers.requireAlias(node.text("alias", "a"), "a");
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;

        boolean passthrough = node.boolValue("passthrough", node.boolValue("keepAll", false));
        JsonNode selects = node.array("select");
        List<JsonNode> keep = new ArrayList<>();
        if (selects != null) {
            for (JsonNode s : selects) {
                if (s.path("keep").asBoolean(false)) {
                    keep.add(s);
                }
            }
        }
        String projection;
        if (passthrough || keep.isEmpty()) {
            // 上游中间表含隐藏列 __dm_rowid，不能用 a.*，按逻辑输出列显式投影。
            projection = logicalProjection(up, alias, dag, flowId, missing, q);
        } else {
            List<String> cols = new ArrayList<>();
            for (JsonNode s : keep) {
                String field = s.path("field").asText("");
                String out = s.path("alias").asText(field);
                cols.add(Identifiers.ref(alias, field, q) + " AS "
                        + Identifiers.quote(Identifiers.requireAlias(out, field), q));
            }
            projection = String.join(",\n  ", cols);
        }

        List<Condition> conditions = Condition.parseAll(node.array("conditions"));
        ConditionCompiler.Compiled where = ConditionCompiler.compile(conditions, alias, q, true);
        ConditionCompiler.Compiled displayWhere = ConditionCompiler.compile(conditions, alias, q, false);

        List<String> order = new ArrayList<>();
        if (selects != null) {
            for (JsonNode s : selects) {
                String sort = s.path("sort").asText("");
                if (!sort.trim().isEmpty()) {
                    String out = s.path("alias").asText(s.path("field").asText(""));
                    order.add(Identifiers.quote(out, q) + " " + sort.trim().toUpperCase(Locale.ROOT));
                }
            }
        }
        Long limit = node.longValue("limit");
        Long offset = node.longValue("offset");

        SqlBuildResult r = new SqlBuildResult();
        r.setSql(selectSql(node.boolValue("distinct", false), projection, upTable, alias,
                where.getExpr(), order, limit, offset));
        r.setDisplaySql(selectSql(node.boolValue("distinct", false), projection, upTable, alias,
                displayWhere.getExpr(), order, limit, offset));
        r.setParams(where.getParams());
        return r;
    }

    private String selectSql(boolean distinct, String projection, String fromTable, String alias,
                             String where, List<String> order, Long limit, Long offset) {
        StringBuilder sb = new StringBuilder();
        sb.append("SELECT ").append(distinct ? "DISTINCT\n  " : "\n  ").append(projection);
        sb.append("\nFROM ").append(fromTable).append(" AS ").append(Identifiers.quote(alias, Identifiers.QuoteStyle.BACKTICK));
        if (where != null && !where.isEmpty()) {
            sb.append("\nWHERE ").append(where);
        }
        if (order != null && !order.isEmpty()) {
            sb.append("\nORDER BY ").append(String.join(", ", order));
        }
        if (limit != null && limit >= 0) {
            sb.append("\nLIMIT ").append(limit);
        }
        if (offset != null && offset > 0) {
            sb.append("\nOFFSET ").append(offset);
        }
        return sb.toString();
    }

    private SqlBuildResult buildGroupBy(DagNode node, Dag dag, long flowId, Set<String> missing) {
        DagNode up = dag.firstUpstream(node.id());
        String upTable = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
        if (up == null) {
            missing.add(node.id() + ":no-upstream");
        }
        String alias = Identifiers.requireAlias(node.text("alias", "a"), "a");
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;

        JsonNode groups = node.array("groupBy");
        if (groups == null) {
            groups = node.array("groups");
        }
        JsonNode aggregates = node.array("aggregates");

        List<String> selects = new ArrayList<>();
        List<String> groupRefs = new ArrayList<>();
        if (groups != null) {
            for (JsonNode g : groups) {
                String field = g.path("field").asText("");
                String out = g.path("alias").asText(field);
                selects.add(Identifiers.ref(alias, field, q)
                        + (out.equals(field) ? "" : " AS " + Identifiers.quote(Identifiers.requireAlias(out, field), q)));
                groupRefs.add(Identifiers.ref(alias, field, q));
            }
        }
        if (aggregates != null) {
            for (JsonNode a : aggregates) {
                String fn = a.path("fn").asText(a.path("func").asText("")).trim().toUpperCase(Locale.ROOT);
                String field = a.path("field").asText("");
                String out = a.path("alias").asText("");
                if (out.isEmpty()) {
                    out = fn.toLowerCase(Locale.ROOT) + "_" + field;
                }
                String agg;
                if ("COUNT".equals(fn) && field.isEmpty()) {
                    agg = "COUNT(*)";
                } else if ("COUNT_DISTINCT".equals(fn)) {
                    agg = "COUNT(DISTINCT " + Identifiers.ref(alias, field, q) + ")";
                } else if ("MEDIAN".equals(fn) && legacyDoris()) {
                    // 2.1.10 无 MEDIAN 聚合，PERCENTILE(col, 0.5) 为精确等价
                    agg = "PERCENTILE(" + Identifiers.ref(alias, field, q) + ", 0.5)";
                } else {
                    agg = fn + "(" + Identifiers.ref(alias, field, q) + ")";
                }
                selects.add(agg + " AS " + Identifiers.quote(Identifiers.requireAlias(out, out), q));
            }
        }

        boolean globalAgg = node.boolValue("globalAgg", node.boolValue("globalAggregate", false));
        List<Condition> having = Condition.parseAll(node.array("having"));
        ConditionCompiler.Compiled havingSql = ConditionCompiler.compile(having, "", q, true);
        ConditionCompiler.Compiled displayHaving = ConditionCompiler.compile(having, "", q, false);
        Long limit = node.longValue("limit");
        Long offset = node.longValue("offset");

        StringBuilder sql = new StringBuilder("SELECT\n  ");
        sql.append(selects.isEmpty()
                ? logicalProjection(up, alias, dag, flowId, missing, q)
                : String.join(",\n  ", selects));
        sql.append("\nFROM ").append(upTable).append(" AS ")
                .append(Identifiers.quote(alias, q));
        if (!globalAgg && !groupRefs.isEmpty()) {
            sql.append("\nGROUP BY ").append(String.join(", ", groupRefs));
        }
        if (!havingSql.getExpr().isEmpty()) {
            sql.append("\nHAVING ").append(havingSql.getExpr());
        }
        if (limit != null && limit >= 0) {
            sql.append("\nLIMIT ").append(limit);
        }
        if (offset != null && offset > 0) {
            sql.append("\nOFFSET ").append(offset);
        }

        StringBuilder display = new StringBuilder("SELECT\n  ");
        display.append(selects.isEmpty()
                ? logicalProjection(up, alias, dag, flowId, missing, q)
                : String.join(",\n  ", selects));
        display.append("\nFROM ").append(upTable).append(" AS ")
                .append(Identifiers.quote(alias, q));
        if (!globalAgg && !groupRefs.isEmpty()) {
            display.append("\nGROUP BY ").append(String.join(", ", groupRefs));
        }
        if (!displayHaving.getExpr().isEmpty()) {
            display.append("\nHAVING ").append(displayHaving.getExpr());
        }
        if (limit != null && limit >= 0) {
            display.append("\nLIMIT ").append(limit);
        }
        if (offset != null && offset > 0) {
            display.append("\nOFFSET ").append(offset);
        }

        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql.toString());
        r.setDisplaySql(display.toString());
        r.setParams(havingSql.getParams());
        return r;
    }

    private SqlBuildResult buildJoin(DagNode node, Dag dag, long flowId, Set<String> missing) {
        DagNode left = dag.upstreamByHandle(node.id(), "in-0");
        DagNode right = dag.upstreamByHandle(node.id(), "in-1");
        String leftTable = left == null ? "<missing_upstream>" : tableOf(left, dag, flowId, missing);
        String rightTable = right == null ? "<missing_upstream>" : tableOf(right, dag, flowId, missing);
        if (left == null) {
            missing.add(node.id() + ":in-0");
        }
        if (right == null) {
            missing.add(node.id() + ":in-1");
        }
        String la = Identifiers.requireAlias(node.text("leftAlias", "a"), "a");
        String ra = Identifiers.requireAlias(node.text("rightAlias", "b"), "b");
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;

        String joinType = node.text("joinType", "INNER").trim().toUpperCase(Locale.ROOT);
        String joinKw;
        switch (joinType) {
            case "LEFT":
                joinKw = "LEFT JOIN";
                break;
            case "RIGHT":
                joinKw = "RIGHT JOIN";
                break;
            case "FULL":
                joinKw = "FULL OUTER JOIN";
                break;
            default:
                joinKw = "INNER JOIN";
                break;
        }

        List<String> on = new ArrayList<>();
        JsonNode keys = node.array("keys");
        if (keys != null) {
            for (JsonNode k : keys) {
                String lf = k.path("left").asText(k.path("leftField").asText(""));
                String rf = k.path("right").asText(k.path("rightField").asText(""));
                if (!lf.isEmpty() && !rf.isEmpty()) {
                    on.add(Identifiers.ref(la, lf, q) + " = " + Identifiers.ref(ra, rf, q));
                }
            }
        }
        JsonNode extra = node.array("extraOn");
        if (extra == null) {
            extra = node.array("extraConditions");
        }
        if (extra != null) {
            for (JsonNode e : extra) {
                String raw = Identifiers.requireRawExpression(e.asText(null));
                if (raw != null) {
                    on.add(raw);
                }
            }
        } else {
            String raw = node.text("extraOn", null);
            if (raw != null) {
                for (String line : raw.split("\\r?\\n")) {
                    String e = Identifiers.requireRawExpression(line);
                    if (e != null) {
                        on.add(e);
                    }
                }
            }
        }

        JsonNode projection = node.array("projection");
        if (projection == null) {
            projection = node.array("select");
        }
        List<String> cols = new ArrayList<>();
        if (projection != null) {
            for (JsonNode p : projection) {
                if (!p.path("keep").asBoolean(false)) {
                    continue;
                }
                String side = p.path("side").asText("a");
                String field = p.path("field").asText("");
                String out = p.path("alias").asText(field);
                String ref = "b".equalsIgnoreCase(side)
                        ? Identifiers.ref(ra, field, q)
                        : Identifiers.ref(la, field, q);
                cols.add(ref + " AS " + Identifiers.quote(Identifiers.requireAlias(out, field), q));
            }
        }

        StringBuilder sql = new StringBuilder("SELECT\n  ");
        sql.append(cols.isEmpty()
                ? joinProjection(left, la, right, ra, dag, flowId, missing, q)
                : String.join(",\n  ", cols));
        sql.append("\nFROM ").append(leftTable).append(" AS ").append(Identifiers.quote(la, q));
        sql.append("\n").append(joinKw).append(" ").append(rightTable).append(" AS ").append(Identifiers.quote(ra, q));
        if (!on.isEmpty()) {
            sql.append("\n  ON ").append(String.join("\n  AND ", on));
        } else {
            sql.append("\n  ON <至少一个等值 Key>");
        }

        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql.toString());
        r.setDisplaySql(sql.toString());
        return r;
    }

    private SqlBuildResult buildUnion(DagNode node, Dag dag, long flowId, Set<String> missing) {
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;
        List<DagEdge> ins = dag.incoming(node.id());
        if (ins.isEmpty()) {
            missing.add(node.id() + ":no-upstream");
        }
        String align = node.text("align", node.text("alignBy", "NAME")).trim().toUpperCase(Locale.ROOT);
        String mode = node.text("mode", node.text("unionType", "ALL")).trim().toUpperCase(Locale.ROOT);
        boolean all = !"DISTINCT".equals(mode);

        JsonNode outputs = node.array("outputs");
        if (outputs == null) {
            outputs = node.array("targets");
        }

        List<String> branches = new ArrayList<>();
        for (int i = 0; i < ins.size(); i++) {
            DagNode up = dag.node(ins.get(i).getSource());
            String table = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
            String aliasLetter = String.valueOf((char) ('a' + i));
            if ("POSITION".equals(align)) {
                branches.add("SELECT\n  " + logicalProjection(up, null, dag, flowId, missing, q)
                        + "\nFROM " + table);
                continue;
            }
            List<String> cols = new ArrayList<>();
            if (outputs != null) {
                for (JsonNode o : outputs) {
                    String name = o.path("name").asText(o.path("target").asText(""));
                    JsonNode mapping = o.has("mapping") ? o.get("mapping") : o.get("sources");
                    String src = null;
                    if (mapping != null) {
                        if (mapping.has(aliasLetter)) {
                            src = mapping.get(aliasLetter).asText(null);
                        } else if (mapping.has(ins.get(i).getSource())) {
                            src = mapping.get(ins.get(i).getSource()).asText(null);
                        } else if (mapping.has(String.valueOf(i))) {
                            src = mapping.get(String.valueOf(i)).asText(null);
                        }
                    }
                    if (name.isEmpty()) {
                        continue;
                    }
                    if (src == null || src.isEmpty()) {
                        cols.add("NULL AS " + Identifiers.quote(name, Identifiers.QuoteStyle.BACKTICK));
                    } else {
                        cols.add(Identifiers.quote(src, Identifiers.QuoteStyle.BACKTICK)
                                + " AS " + Identifiers.quote(name, Identifiers.QuoteStyle.BACKTICK));
                    }
                }
            }
            branches.add("SELECT\n  " + (cols.isEmpty()
                    ? logicalProjection(up, null, dag, flowId, missing, q)
                    : String.join(",\n  ", cols))
                    + "\nFROM " + table);
        }

        String body = String.join("\nUNION ALL\n", branches);
        String sql;
        if (all) {
            sql = body;
        } else {
            sql = "SELECT DISTINCT * FROM (\n" + body + "\n) union_distinct";
        }
        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql);
        r.setDisplaySql(sql);
        return r;
    }

    private SqlBuildResult buildConvert(DagNode node, Dag dag, long flowId, Set<String> missing) {
        DagNode up = dag.firstUpstream(node.id());
        String upTable = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
        if (up == null) {
            missing.add(node.id() + ":no-upstream");
        }
        String alias = Identifiers.requireAlias(node.text("alias", "a"), "a");
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;
        List<OutputColumn> upCols = up == null ? new ArrayList<>()
                : outputColumns(up, dag, flowId, missing, 0);
        List<ConvertRow> rows = parseConversions(node);
        validateConversions(node, rows, upCols);

        List<String> selects = new ArrayList<>();
        for (OutputColumn column : upCols) {
            ConvertRow row = matchConversion(rows, column.getName());
            if (row != null && row.remove) {
                continue;
            }
            String base = Identifiers.ref(alias, column.getName(), q);
            String expr = row == null ? base : convertExpression(base, row);
            String out = outputName(row, column.getName());
            if (expr.equals(base) && out.equals(column.getName())) {
                selects.add(base);
            } else {
                selects.add(expr + " AS " + Identifiers.quote(Identifiers.requireAlias(out, column.getName()), q));
            }
        }

        String sql = "SELECT\n  " + String.join(",\n  ", selects)
                + "\nFROM " + upTable + " AS " + Identifiers.quote(alias, q);
        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql);
        r.setDisplaySql(sql);
        return r;
    }

    private SqlBuildResult buildCalculator(DagNode node, Dag dag, long flowId, Set<String> missing) {
        DagNode up = dag.firstUpstream(node.id());
        String upTable = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
        if (up == null) {
            missing.add(node.id() + ":no-upstream");
        }
        String alias = Identifiers.requireAlias(node.text("alias", "a"), "a");
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;
        List<OutputColumn> upCols = up == null ? new ArrayList<>()
                : outputColumns(up, dag, flowId, missing, 0);
        List<CalculatorRow> rows = parseCalculations(node);
        validateCalculations(node, rows, upCols);

        List<String> selects = new ArrayList<>();
        for (OutputColumn column : upCols) {
            selects.add(Identifiers.ref(alias, column.getName(), q));
        }
        for (CalculatorRow row : rows) {
            CalcSpec spec = CALC_SPECS.get(row.operation);
            String a = calculatorFieldOperand(alias, upCols, row.fieldA, q);
            String b = spec.arity >= 2
                    ? calculatorArgumentOperand(alias, upCols, row.argBType, row.fieldB,
                            row.literalB, q)
                    : null;
            String c = spec.arity >= 3
                    ? calculatorArgumentOperand(alias, upCols, row.argCType, row.fieldC,
                            row.literalC, q)
                    : null;
            selects.add("CAST(" + calculatorExpression(row, a, b, c) + " AS "
                    + calculatorCastType(node, row, spec) + ") AS "
                    + Identifiers.quote(row.output, q));
        }

        String sql = "SELECT\n  " + String.join(",\n  ", selects)
                + "\nFROM " + upTable + " AS " + Identifiers.quote(alias, q);
        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql);
        r.setDisplaySql(sql);
        return r;
    }

    private SqlBuildResult buildFormula(DagNode node, Dag dag, long flowId, Set<String> missing) {
        DagNode up = dag.firstUpstream(node.id());
        String upTable = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
        if (up == null) {
            missing.add(node.id() + ":no-upstream");
        }
        String alias = Identifiers.requireAlias(node.text("alias", "a"), "a");
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;
        List<OutputColumn> upCols = up == null ? new ArrayList<>()
                : outputColumns(up, dag, flowId, missing, 0);
        List<FormulaRow> rows = parseFormulas(node);
        List<String> expressions = compileFormulas(node, rows, upCols, alias, q);

        List<String> selects = new ArrayList<>();
        for (OutputColumn column : upCols) {
            selects.add(Identifiers.ref(alias, column.getName(), q));
        }
        for (int i = 0; i < rows.size(); i++) {
            FormulaRow row = rows.get(i);
            selects.add("CAST(" + expressions.get(i) + " AS " + formulaCastType(node, row) + ") AS "
                    + Identifiers.quote(row.output, q));
        }

        String sql = "SELECT\n  " + String.join(",\n  ", selects)
                + "\nFROM " + upTable + " AS " + Identifiers.quote(alias, q);
        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql);
        r.setDisplaySql(sql);
        return r;
    }

    // ------------------------------------------------------- replace null

    private static final Set<String> REPLACE_STRATEGIES = new LinkedHashSet<>(
            java.util.Arrays.asList("VALUE", "MAX", "MIN", "AVG", "MEDIAN", "MODE"));

    private static final Set<String> REPLACE_MATCHES = new LinkedHashSet<>(
            java.util.Arrays.asList("NULL", "EMPTY", "BOTH"));

    private static final class ReplaceRule {
        final String field;
        final String strategy;
        final String value;
        final String output;
        final String comment;
        /** 匹配目标：NULL（默认）/ EMPTY / BOTH。 */
        final String match;

        ReplaceRule(String field, String strategy, String value, String output, String comment,
                    String match) {
            this.field = field;
            this.strategy = strategy;
            this.value = value;
            this.output = output;
            this.comment = comment;
            this.match = match;
        }

        boolean inPlace(String columnName) {
            return output.isEmpty() || output.equalsIgnoreCase(columnName);
        }
    }

    private static boolean isNumericType(String type) {
        String t = type == null ? "" : type.trim().toUpperCase(Locale.ROOT);
        return t.startsWith("TINYINT") || t.startsWith("SMALLINT") || t.startsWith("INT")
                || t.startsWith("INTEGER") || t.startsWith("BIGINT") || t.startsWith("LARGEINT")
                || t.startsWith("FLOAT") || t.startsWith("DOUBLE") || t.startsWith("DECIMAL")
                || t.startsWith("NUMERIC");
    }

    private static boolean isStringType(String type) {
        String t = type == null ? "" : type.trim().toUpperCase(Locale.ROOT);
        return t.startsWith("STRING") || t.startsWith("VARCHAR") || t.startsWith("CHAR")
                || t.startsWith("TEXT");
    }

    private static boolean isNumericLiteral(String value) {
        if (value == null) {
            return false;
        }
        String v = value.trim();
        if (v.isEmpty()) {
            return false;
        }
        try {
            new java.math.BigDecimal(v);
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private List<ReplaceRule> parseReplaceRules(DagNode node) {
        List<ReplaceRule> rules = new ArrayList<>();
        JsonNode arr = node.array("rules");
        if (arr == null) {
            return rules;
        }
        for (JsonNode r : arr) {
            // treatEmptyAsNull 已废弃：旧 DAG 里的该字段直接忽略；match 缺省按 NULL。
            String match = r.path("match").asText("").trim().toUpperCase(Locale.ROOT);
            rules.add(new ReplaceRule(
                    r.path("field").asText("").trim(),
                    r.path("strategy").asText("").trim().toUpperCase(Locale.ROOT),
                    r.hasNonNull("value") ? r.get("value").asText() : null,
                    r.path("output").asText("").trim(),
                    r.path("comment").asText(null),
                    match.isEmpty() ? "NULL" : match));
        }
        return rules;
    }

    private static ReplaceRule findReplaceRule(List<ReplaceRule> rules, String column) {
        for (ReplaceRule rule : rules) {
            if (rule.field.equalsIgnoreCase(column)) {
                return rule;
            }
        }
        return null;
    }

    private static String replaceOutputType(ReplaceRule rule, OutputColumn column) {
        if ("AVG".equals(rule.strategy) || "MEDIAN".equals(rule.strategy)) {
            return "DOUBLE";
        }
        return column.getDorisType();
    }

    private void validateReplaceRules(DagNode node, List<ReplaceRule> rules,
                                      List<OutputColumn> upCols) {
        if (upCols.isEmpty()) {
            throw paramError(node, "REPLACE_UPSTREAM_UNKNOWN",
                    "替换缺失值无法确定上游字段，请先配置上游节点并获取字段");
        }
        if (rules.isEmpty()) {
            throw paramError(node, "REPLACE_RULES_EMPTY",
                    "替换缺失值至少需要配置一条规则");
        }
        Set<String> fields = new LinkedHashSet<>();
        Set<String> outputs = new LinkedHashSet<>();
        for (OutputColumn column : upCols) {
            outputs.add(column.getName().toLowerCase(Locale.ROOT));
        }
        for (ReplaceRule rule : rules) {
            if (rule.field.isEmpty()) {
                throw paramError(node, "REPLACE_FIELD_MISSING",
                        "替换缺失值的字段不能为空");
            }
            if (!fields.add(rule.field.toLowerCase(Locale.ROOT))) {
                throw paramError(node, "REPLACE_RULE_DUPLICATE",
                        "同一字段只能配置一条替换规则：" + rule.field);
            }
            OutputColumn column = findColumn(upCols, rule.field);
            if (column == null) {
                throw paramError(node, "REPLACE_FIELD_UNKNOWN",
                        "替换缺失值引用了不存在的字段：" + rule.field);
            }
            if (!REPLACE_STRATEGIES.contains(rule.strategy)) {
                throw paramError(node, "REPLACE_STRATEGY_INVALID",
                        rule.strategy.isEmpty()
                                ? "替换缺失值的策略不能为空"
                                : "替换缺失值不支持的策略：" + rule.strategy);
            }
            if (!REPLACE_MATCHES.contains(rule.match)) {
                throw paramError(node, "REPLACE_MATCH_INVALID",
                        "替换缺失值的匹配方式不支持：" + rule.match
                                + "（可选 NULL、EMPTY、BOTH）");
            }
            if (!"NULL".equals(rule.match) && !"VALUE".equals(rule.strategy)) {
                throw paramError(node, "REPLACE_MATCH_UNSUPPORTED",
                        "字段 " + column.getName() + " 的匹配方式 " + rule.match
                                + " 只支持自定义值策略；请将策略改为自定义值");
            }
            boolean numeric = isNumericType(column.getDorisType());
            if (!"VALUE".equals(rule.strategy) && !numeric) {
                throw paramError(node, "REPLACE_STRATEGY_UNSUPPORTED",
                        "字段 " + column.getName() + " 不是数字类型，只能选择自定义值");
            }
            if ("VALUE".equals(rule.strategy)) {
                if (rule.value == null) {
                    throw paramError(node, "REPLACE_VALUE_MISSING",
                            "字段 " + column.getName() + " 的自定义替换值不能为空");
                }
                if (numeric && !isNumericLiteral(rule.value)) {
                    throw paramError(node, "REPLACE_VALUE_INVALID",
                            "字段 " + column.getName() + " 的自定义替换值必须是数字：" + rule.value);
                }
            }
            if (rule.inPlace(column.getName())) {
                continue;
            }
            String out = requireOutputName(node, rule.output, "REPLACE_OUTPUT_INVALID",
                    "替换缺失值");
            if (!outputs.add(out.toLowerCase(Locale.ROOT))) {
                throw paramError(node, "REPLACE_OUTPUT_DUPLICATE",
                        "替换缺失值输出字段重名：" + out);
            }
        }
    }

    private String replaceExpression(ReplaceRule rule, OutputColumn column,
                                     String alias, Map<ReplaceRule, String> statAliases,
                                     Identifiers.QuoteStyle q) {
        String ref = Identifiers.ref(alias, column.getName(), q);
        boolean numeric = isNumericType(column.getDorisType());
        if ("VALUE".equals(rule.strategy)) {
            String literal = numeric ? rule.value.trim() : stringLiteral(rule.value);
            switch (rule.match) {
                case "EMPTY":
                    return "CASE WHEN " + ref + " IS NULL THEN NULL WHEN " + ref
                            + " = '' THEN " + literal + " ELSE " + ref + " END";
                case "BOTH":
                    return "CASE WHEN " + ref + " IS NULL OR " + ref + " = '' THEN "
                            + literal + " ELSE " + ref + " END";
                default:
                    return "COALESCE(" + ref + ", " + literal + ")";
            }
        }
        String statRef = "`dm_stat`." + Identifiers.quote(statAliases.get(rule), q);
        return "CAST(COALESCE(" + ref + ", " + statRef + ") AS "
                + replaceOutputType(rule, column) + ")";
    }

    /**
     * 统计值统一预计算到单个 dm_stat CTE，避免 COALESCE 内逐行子查询，且必须恒为 1 行。
     * MODE 是标量子查询、不含聚合函数；若全为 MODE 仍带 FROM，CTE 会按上游行数逐行返回，
     * CROSS JOIN 会把主输出放大 N 倍。故无聚合统计时生成不带 FROM 的 SELECT；
     * 含聚合统计时聚合函数无 GROUP BY，同样恒为 1 行。
     */
    private String replaceStatCte(List<ReplaceRule> rules, Map<ReplaceRule, String> statAliases,
                                  String upTable, Identifiers.QuoteStyle q) {
        List<String> selects = new ArrayList<>();
        int modeIndex = 0;
        boolean hasAggregate = false;
        for (ReplaceRule rule : rules) {
            String statAlias = statAliases.get(rule);
            if (statAlias == null) {
                continue;
            }
            String col = Identifiers.quote(rule.field, q);
            String expr;
            switch (rule.strategy) {
                case "MAX":
                    expr = "MAX(" + col + ")";
                    hasAggregate = true;
                    break;
                case "MIN":
                    expr = "MIN(" + col + ")";
                    hasAggregate = true;
                    break;
                case "AVG":
                    expr = "AVG(" + col + ")";
                    hasAggregate = true;
                    break;
                case "MEDIAN":
                    expr = "PERCENTILE(" + col + ", 0.5)";
                    hasAggregate = true;
                    break;
                case "MODE":
                    // 并列取最小、排除 NULL
                    expr = "(SELECT " + col + " FROM " + upTable + " AS `dm_mode_" + modeIndex++
                            + "` WHERE " + col + " IS NOT NULL GROUP BY " + col
                            + " ORDER BY COUNT(*) DESC, " + col + " ASC LIMIT 1)";
                    break;
                default:
                    throw new IllegalStateException("unreachable strategy " + rule.strategy);
            }
            selects.add(expr + " AS " + Identifiers.quote(statAlias, q));
        }
        StringBuilder cte = new StringBuilder("WITH dm_stat AS (\n  SELECT ")
                .append(String.join(",\n         ", selects));
        if (hasAggregate) {
            cte.append("\n  FROM ").append(upTable);
        }
        return cte.append("\n)\n").toString();
    }

    private String statAlias(String strategy, String field, Set<String> used) {
        String sanitized = field.replaceAll("[^A-Za-z0-9_]", "_");
        String base = "dm_" + strategy.toLowerCase(Locale.ROOT) + "_" + sanitized;
        String name = base;
        int suffix = 2;
        while (!used.add(name.toLowerCase(Locale.ROOT))) {
            name = base + "_" + suffix++;
        }
        return name;
    }

    private SqlBuildResult buildReplaceNull(DagNode node, Dag dag, long flowId, Set<String> missing) {
        DagNode up = dag.firstUpstream(node.id());
        String upTable = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
        if (up == null) {
            missing.add(node.id() + ":no-upstream");
        }
        String alias = Identifiers.requireAlias(node.text("alias", "a"), "a");
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;
        List<OutputColumn> upCols = up == null ? new ArrayList<>()
                : outputColumns(up, dag, flowId, missing, 0);
        List<ReplaceRule> rules = parseReplaceRules(node);
        validateReplaceRules(node, rules, upCols);

        Map<ReplaceRule, String> statAliases = new LinkedHashMap<>();
        Set<String> takenAliases = new LinkedHashSet<>();
        for (ReplaceRule rule : rules) {
            if ("VALUE".equals(rule.strategy)) {
                continue;
            }
            statAliases.put(rule, statAlias(rule.strategy, rule.field, takenAliases));
        }

        List<String> selects = new ArrayList<>();
        for (OutputColumn column : upCols) {
            ReplaceRule rule = findReplaceRule(rules, column.getName());
            if (rule != null && rule.inPlace(column.getName())) {
                selects.add(replaceExpression(rule, column, alias, statAliases, q)
                        + " AS " + Identifiers.quote(column.getName(), q));
            } else {
                selects.add(Identifiers.ref(alias, column.getName(), q));
            }
        }
        for (ReplaceRule rule : rules) {
            OutputColumn column = findColumn(upCols, rule.field);
            if (rule.inPlace(column.getName())) {
                continue;
            }
            selects.add(replaceExpression(rule, column, alias, statAliases, q)
                    + " AS " + Identifiers.quote(rule.output, q));
        }

        StringBuilder sql = new StringBuilder();
        if (!statAliases.isEmpty()) {
            sql.append(replaceStatCte(rules, statAliases, upTable, q));
        }
        sql.append("SELECT\n  ").append(String.join(",\n  ", selects))
                .append("\nFROM ").append(upTable).append(" AS ")
                .append(Identifiers.quote(alias, q));
        if (!statAliases.isEmpty()) {
            sql.append("\nCROSS JOIN `dm_stat`");
        }
        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql.toString());
        r.setDisplaySql(sql.toString());
        return r;
    }

    // ---------------------------------------------------------- sort rows

    private static final class SortKey {
        final String field;
        final String direction;
        final List<String> values;

        SortKey(String field, String direction, List<String> values) {
            this.field = field;
            this.direction = direction;
            this.values = values;
        }
    }

    private static final Set<String> SORT_FUNCTIONS = new LinkedHashSet<>(
            java.util.Arrays.asList("ROW_NUMBER", "RANK", "DENSE_RANK"));

    private List<SortKey> parseSortKeys(JsonNode arr) {
        List<SortKey> keys = new ArrayList<>();
        if (arr == null) {
            return keys;
        }
        for (JsonNode k : arr) {
            List<String> values = new ArrayList<>();
            JsonNode v = k.get("values");
            if (v != null && v.isArray()) {
                for (JsonNode item : v) {
                    values.add(item.asText(""));
                }
            }
            keys.add(new SortKey(
                    k.path("field").asText("").trim(),
                    k.path("direction").asText("").trim().toUpperCase(Locale.ROOT),
                    values));
        }
        return keys;
    }

    private static List<String> fieldNameList(JsonNode arr) {
        List<String> list = new ArrayList<>();
        if (arr == null) {
            return list;
        }
        for (JsonNode n : arr) {
            String name = n.isObject() ? n.path("field").asText("") : n.asText("");
            list.add(name.trim());
        }
        return list;
    }

    private void validateSortKeys(DagNode node, List<SortKey> keys, List<OutputColumn> upCols,
                                  String label, boolean allowCustom) {
        for (SortKey key : keys) {
            if (key.field.isEmpty()) {
                throw paramError(node, "SORT_FIELD_MISSING",
                        label + "的排序字段不能为空");
            }
            OutputColumn column = findColumn(upCols, key.field);
            if (column == null) {
                throw paramError(node, "SORT_FIELD_UNKNOWN",
                        label + "引用了不存在的字段：" + key.field);
            }
            if (!"ASC".equals(key.direction) && !"DESC".equals(key.direction)
                    && !(allowCustom && "CUSTOM".equals(key.direction))) {
                throw paramError(node, "SORT_DIRECTION_INVALID",
                        label + "不支持的排序方向：" + key.direction);
            }
            if ("CUSTOM".equals(key.direction)) {
                if (key.values.isEmpty()) {
                    throw paramError(node, "SORT_VALUES_EMPTY",
                            label + "的自定义排序值至少需要一个：" + key.field);
                }
                if (isNumericType(column.getDorisType())) {
                    for (String value : key.values) {
                        if (!isNumericLiteral(value)) {
                            throw paramError(node, "SORT_VALUE_INVALID",
                                    label + "的自定义排序值必须是数字：" + value);
                        }
                    }
                }
            }
        }
    }

    private void validateSortRows(DagNode node, List<OutputColumn> upCols,
                                  boolean simpleEnabled, List<SortKey> keys,
                                  boolean groupEnabled, List<String> partitionBy,
                                  List<SortKey> groupOrder, String groupFunction,
                                  String groupOutput, boolean sequenceEnabled,
                                  String sequenceOutput, boolean emitSequence,
                                  boolean emitGroup) {
        if (upCols.isEmpty()) {
            throw paramError(node, "SORT_UPSTREAM_UNKNOWN",
                    "排序节点无法确定上游字段，请先配置上游节点并获取字段");
        }
        Set<String> outputs = new LinkedHashSet<>();
        for (OutputColumn column : upCols) {
            outputs.add(column.getName().toLowerCase(Locale.ROOT));
        }
        if (simpleEnabled) {
            if (keys.isEmpty()) {
                throw paramError(node, "SORT_KEYS_EMPTY",
                        "简单排序至少需要一个排序字段");
            }
            validateSortKeys(node, keys, upCols, "简单排序", true);
        }
        if (groupEnabled) {
            if (partitionBy.isEmpty()) {
                throw paramError(node, "SORT_PARTITION_EMPTY",
                        "组内排序至少需要一个分区字段");
            }
            for (String field : partitionBy) {
                if (field.isEmpty()) {
                    throw paramError(node, "SORT_PARTITION_EMPTY",
                            "组内排序的分区字段不能为空");
                }
                if (findColumn(upCols, field) == null) {
                    throw paramError(node, "SORT_FIELD_UNKNOWN",
                            "组内排序引用了不存在的分区字段：" + field);
                }
            }
            if (groupOrder.isEmpty()) {
                throw paramError(node, "SORT_GROUP_ORDER_EMPTY",
                        "组内排序至少需要一个排序字段");
            }
            validateSortKeys(node, groupOrder, upCols, "组内排序", false);
            if (!SORT_FUNCTIONS.contains(groupFunction)) {
                throw paramError(node, "SORT_FUNCTION_INVALID",
                        groupFunction.isEmpty()
                                ? "组内排序的窗口函数不能为空"
                                : "组内排序不支持的窗口函数：" + groupFunction);
            }
            if (groupOutput.isEmpty()) {
                throw paramError(node, "SORT_GROUP_OUTPUT_EMPTY",
                        "组内排序的名次列名不能为空");
            }
            String out = requireOutputName(node, groupOutput, "SORT_OUTPUT_INVALID", "排序");
            if (!outputs.add(out.toLowerCase(Locale.ROOT))) {
                throw paramError(node, "SORT_OUTPUT_DUPLICATE",
                        "排序输出字段重名：" + out);
            }
        }
        if (emitSequence) {
            if (sequenceOutput.isEmpty()) {
                throw paramError(node, "SORT_SEQUENCE_OUTPUT_EMPTY",
                        "启用顺序列时必须填写顺序列名");
            }
            String out = requireOutputName(node, sequenceOutput, "SORT_OUTPUT_INVALID", "排序");
            if (!outputs.add(out.toLowerCase(Locale.ROOT))) {
                throw paramError(node, "SORT_OUTPUT_DUPLICATE",
                        "排序输出字段重名：" + out);
            }
        }
    }

    private List<String> finalSortOrder(String alias, List<OutputColumn> upCols,
                                        boolean simpleEnabled, List<SortKey> keys,
                                        boolean groupEnabled, List<String> partitionBy,
                                        List<SortKey> groupOrder, Identifiers.QuoteStyle q) {
        List<String> order = new ArrayList<>();
        if (simpleEnabled && !keys.isEmpty()) {
            for (SortKey key : keys) {
                OutputColumn column = findColumn(upCols, key.field);
                String ref = Identifiers.ref(alias, column.getName(), q);
                if ("CUSTOM".equals(key.direction)) {
                    List<String> literals = new ArrayList<>();
                    boolean numeric = isNumericType(column.getDorisType());
                    for (String value : key.values) {
                        literals.add(numeric ? value.trim() : stringLiteral(value));
                    }
                    String fieldExpr = "FIELD(" + ref + ", " + String.join(", ", literals) + ")";
                    order.add("(CASE WHEN " + ref + " IS NULL OR " + fieldExpr
                            + " = 0 THEN 1 ELSE 0 END)");
                    order.add(fieldExpr + " ASC");
                } else {
                    order.add(ref + " " + key.direction);
                }
            }
            return order;
        }
        if (groupEnabled) {
            for (String field : partitionBy) {
                order.add(Identifiers.ref(alias, findColumn(upCols, field).getName(), q) + " ASC");
            }
            for (SortKey key : groupOrder) {
                order.add(Identifiers.ref(alias, findColumn(upCols, key.field).getName(), q)
                        + " " + key.direction);
            }
        }
        return order;
    }

    private SqlBuildResult buildSortRows(DagNode node, Dag dag, long flowId, Set<String> missing) {
        DagNode up = dag.firstUpstream(node.id());
        String upTable = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
        if (up == null) {
            missing.add(node.id() + ":no-upstream");
        }
        String alias = Identifiers.requireAlias(node.text("alias", "a"), "a");
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;
        List<OutputColumn> upCols = up == null ? new ArrayList<>()
                : outputColumns(up, dag, flowId, missing, 0);

        boolean sequenceEnabled = node.boolValue("sequenceEnabled", false);
        String sequenceOutput = node.text("sequenceOutput", "").trim();
        boolean simpleEnabled = node.boolValue("simpleEnabled", false);
        List<SortKey> keys = parseSortKeys(node.array("keys"));
        boolean groupEnabled = node.boolValue("groupEnabled", false);
        List<String> partitionBy = fieldNameList(node.array("partitionBy"));
        List<SortKey> groupOrder = parseSortKeys(node.array("groupOrderBy"));
        String groupFunction = node.text("groupFunction", "").trim().toUpperCase(Locale.ROOT);
        String groupOutput = node.text("groupOutput", "").trim();

        boolean hasFinalOrder = (simpleEnabled && !keys.isEmpty()) || groupEnabled;
        boolean emitSequence = sequenceEnabled && hasFinalOrder;
        boolean emitGroup = groupEnabled;
        validateSortRows(node, upCols, simpleEnabled, keys, groupEnabled, partitionBy,
                groupOrder, groupFunction, groupOutput, sequenceEnabled, sequenceOutput,
                emitSequence, emitGroup);
        List<String> order = finalSortOrder(alias, upCols, simpleEnabled, keys, groupEnabled,
                partitionBy, groupOrder, q);

        List<String> selects = new ArrayList<>();
        for (OutputColumn column : upCols) {
            selects.add(Identifiers.ref(alias, column.getName(), q));
        }
        if (emitSequence) {
            selects.add("ROW_NUMBER() OVER (ORDER BY " + String.join(", ", order) + ") AS "
                    + Identifiers.quote(sequenceOutput, q));
        }
        if (emitGroup) {
            List<String> partitionRefs = new ArrayList<>();
            for (String field : partitionBy) {
                partitionRefs.add(Identifiers.ref(alias, findColumn(upCols, field).getName(), q));
            }
            List<String> groupRefs = new ArrayList<>();
            for (SortKey key : groupOrder) {
                groupRefs.add(Identifiers.ref(alias, findColumn(upCols, key.field).getName(), q)
                        + " " + key.direction);
            }
            selects.add(groupFunction + "() OVER (PARTITION BY "
                    + String.join(", ", partitionRefs) + " ORDER BY "
                    + String.join(", ", groupRefs) + ") AS "
                    + Identifiers.quote(groupOutput, q));
        }

        StringBuilder sql = new StringBuilder("SELECT\n  ")
                .append(String.join(",\n  ", selects))
                .append("\nFROM ").append(upTable).append(" AS ")
                .append(Identifiers.quote(alias, q));
        if (!order.isEmpty()) {
            sql.append("\nORDER BY ").append(String.join(", ", order));
        }
        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql.toString());
        r.setDisplaySql(sql.toString());
        return r;
    }

    // ------------------------------------------------------- split fields

    private static final class SplitPart {
        final Integer index;
        String output;
        final String comment;

        SplitPart(Integer index, String output, String comment) {
            this.index = index;
            this.output = output;
            this.comment = comment;
        }
    }

    private List<SplitPart> parseSplitParts(DagNode node) {
        List<SplitPart> parts = new ArrayList<>();
        JsonNode arr = node.array("parts");
        if (arr == null) {
            return parts;
        }
        for (JsonNode p : arr) {
            Integer index = intOrNull(p.get("index"));
            parts.add(new SplitPart(index, p.path("output").asText("").trim(),
                    p.path("comment").asText(null)));
        }
        return parts;
    }

    private void validateSplitFields(DagNode node, List<OutputColumn> upCols,
                                     OutputColumn sourceColumn, String delimiter,
                                     List<SplitPart> parts) {
        if (upCols.isEmpty()) {
            throw paramError(node, "SPLIT_UPSTREAM_UNKNOWN",
                    "拆分字段无法确定上游字段，请先配置上游节点并获取字段");
        }
        if (sourceColumn == null) {
            throw paramError(node, "SPLIT_FIELD_UNKNOWN",
                    "拆分字段引用了不存在的字段：" + node.text("field", "").trim());
        }
        if (delimiter == null || delimiter.isEmpty()) {
            throw paramError(node, "SPLIT_DELIMITER_EMPTY", "拆分字段的分隔符不能为空");
        }
        if (parts.isEmpty()) {
            throw paramError(node, "SPLIT_PARTS_EMPTY", "拆分字段至少需要配置一个输出片段");
        }
        Set<Integer> indexes = new LinkedHashSet<>();
        for (SplitPart part : parts) {
            if (part.index == null || part.index < 1) {
                throw paramError(node, "SPLIT_INDEX_INVALID",
                        "拆分片段的序号必须从 1 开始：" + part.index);
            }
            if (!indexes.add(part.index)) {
                throw paramError(node, "SPLIT_INDEX_DUPLICATE",
                        "拆分片段的序号不能重复：" + part.index);
            }
        }
        assignSplitOutputNames(node, parts, upCols);
    }

    /**
     * 拆分多列输出名：用户填写的先占位并校验重名；留空的按片段序号生成
     * split_&lt;index&gt;，与上游或已占用名冲突时追加 _2/_3…。SQL 构建与
     * outputColumns 都经由此处，保证预览/运行列名一致。
     */
    private static void assignSplitOutputNames(DagNode node, List<SplitPart> parts,
                                               List<OutputColumn> upCols) {
        Set<String> used = new LinkedHashSet<>();
        for (OutputColumn column : upCols) {
            used.add(column.getName().toLowerCase(Locale.ROOT));
        }
        for (SplitPart part : parts) {
            if (part.output.isEmpty()) {
                continue;
            }
            String out = requireOutputName(node, part.output, "SPLIT_OUTPUT_INVALID", "拆分字段");
            if (!used.add(out.toLowerCase(Locale.ROOT))) {
                throw paramError(node, "SPLIT_OUTPUT_DUPLICATE",
                        "拆分字段输出字段重名：" + out);
            }
            part.output = out;
        }
        for (SplitPart part : parts) {
            if (!part.output.isEmpty()) {
                continue;
            }
            part.output = uniqueColumnName("split_" + part.index, used);
        }
    }

    private static String splitPartExpression(String ref, String delimiter, SplitPart part,
                                              boolean trim, boolean emptyAsNull) {
        String delimiterLiteral = stringLiteral(delimiter);
        String base;
        if (part.index == 1) {
            // SPLIT_PART 在值不含分隔符时返回 NULL；第 1 段按 Hop 语义回退为原值
            base = "(CASE WHEN LOCATE(" + delimiterLiteral + ", " + ref + ") = 0 THEN " + ref
                    + " ELSE SPLIT_PART(" + ref + ", " + delimiterLiteral + ", 1) END)";
        } else {
            base = "SPLIT_PART(" + ref + ", " + delimiterLiteral + ", " + part.index + ")";
        }
        if (trim) {
            base = "TRIM(" + base + ")";
        }
        if (emptyAsNull) {
            return "NULLIF(" + base + ", '')";
        }
        return "CASE WHEN " + ref + " IS NULL THEN NULL ELSE IFNULL(" + base + ", '') END";
    }

    private SqlBuildResult buildSplitFields(DagNode node, Dag dag, long flowId,
                                            Set<String> missing) {
        DagNode up = dag.firstUpstream(node.id());
        String upTable = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
        if (up == null) {
            missing.add(node.id() + ":no-upstream");
        }
        String alias = Identifiers.requireAlias(node.text("alias", "a"), "a");
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;
        List<OutputColumn> upCols = up == null ? new ArrayList<>()
                : outputColumns(up, dag, flowId, missing, 0);
        String field = node.text("field", "").trim();
        OutputColumn sourceColumn = findColumn(upCols, field);
        String delimiter = node.text("delimiter", null);
        List<SplitPart> parts = parseSplitParts(node);
        validateSplitFields(node, upCols, sourceColumn, delimiter, parts);

        boolean keepOriginal = node.boolValue("keepOriginal", true);
        boolean trim = node.boolValue("trim", true);
        boolean emptyAsNull = node.boolValue("emptyAsNull", true);
        String ref = Identifiers.ref(alias, sourceColumn.getName(), q);

        List<String> selects = new ArrayList<>();
        for (OutputColumn column : upCols) {
            if (column.getName().equals(sourceColumn.getName()) && !keepOriginal) {
                continue;
            }
            selects.add(Identifiers.ref(alias, column.getName(), q));
        }
        for (SplitPart part : parts) {
            selects.add(splitPartExpression(ref, delimiter, part, trim, emptyAsNull)
                    + " AS " + Identifiers.quote(part.output, q));
        }

        String sql = "SELECT\n  " + String.join(",\n  ", selects)
                + "\nFROM " + upTable + " AS " + Identifiers.quote(alias, q);
        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql);
        r.setDisplaySql(sql);
        return r;
    }

    // -------------------------------------------------- split fields to rows

    private static String uniqueAlias(List<OutputColumn> upCols, String base, Set<String> taken) {
        String name = base;
        int suffix = 2;
        while (containsColumn(upCols, name) || taken.contains(name.toLowerCase(Locale.ROOT))) {
            name = base + "_" + suffix++;
        }
        taken.add(name.toLowerCase(Locale.ROOT));
        return name;
    }

    private static boolean containsColumn(List<OutputColumn> upCols, String name) {
        for (OutputColumn column : upCols) {
            if (column.getName().equalsIgnoreCase(name)) {
                return true;
            }
        }
        return false;
    }

    private static final class SplitRowsPlan {
        final String output;
        final boolean inPlace;

        SplitRowsPlan(String output, boolean inPlace) {
            this.output = output;
            this.inPlace = inPlace;
        }
    }

    /**
     * 拆分多行输出规则（SQL 构建与 outputColumns 共用）：
     * appendAsNewColumn=true 时始终作为新列追加，output 为空则生成 split_rows；
     * 缺省/false 时 output 为空或等于源字段名则原地炸裂，其余保持追加新列的旧语义。
     */
    private SplitRowsPlan planSplitRows(DagNode node, List<OutputColumn> upCols,
                                        OutputColumn sourceColumn, String positionOutput) {
        String raw = node.text("output", "").trim();
        boolean appendAsNewColumn = node.boolValue("appendAsNewColumn", false);
        if (sourceColumn == null) {
            // 字段不存在的错误由 validateSplitRows 给出，这里避免空指针。
            return new SplitRowsPlan(raw, true);
        }
        if (appendAsNewColumn) {
            if (raw.isEmpty()) {
                Set<String> used = new LinkedHashSet<>();
                for (OutputColumn column : upCols) {
                    used.add(column.getName().toLowerCase(Locale.ROOT));
                }
                if (positionOutput != null && !positionOutput.isEmpty()) {
                    used.add(positionOutput.toLowerCase(Locale.ROOT));
                }
                return new SplitRowsPlan(uniqueColumnName("split_rows", used), false);
            }
            return new SplitRowsPlan(requireOutputName(node, raw, "SPLIT_OUTPUT_INVALID",
                    "拆分字段为多行"), false);
        }
        if (raw.isEmpty() || raw.equals(sourceColumn.getName())) {
            return new SplitRowsPlan(sourceColumn.getName(), true);
        }
        return new SplitRowsPlan(requireOutputName(node, raw, "SPLIT_OUTPUT_INVALID",
                "拆分字段为多行"), false);
    }

    private void validateSplitRows(DagNode node, List<OutputColumn> upCols,
                                   OutputColumn sourceColumn, String delimiter, SplitRowsPlan plan,
                                   boolean keepOriginal, String positionOutput) {
        if (upCols.isEmpty()) {
            throw paramError(node, "SPLIT_UPSTREAM_UNKNOWN",
                    "拆分字段为多行无法确定上游字段，请先配置上游节点并获取字段");
        }
        if (sourceColumn == null) {
            throw paramError(node, "SPLIT_FIELD_UNKNOWN",
                    "拆分字段为多行引用了不存在的字段：" + node.text("field", "").trim());
        }
        if (delimiter == null || delimiter.isEmpty()) {
            throw paramError(node, "SPLIT_DELIMITER_EMPTY", "拆分字段的分隔符不能为空");
        }
        String out = plan.output;
        boolean inPlace = plan.inPlace;
        Set<String> outputs = new LinkedHashSet<>();
        for (OutputColumn column : upCols) {
            if (inPlace) {
                continue;
            }
            if (column.getName().equals(sourceColumn.getName()) && !keepOriginal) {
                continue;
            }
            outputs.add(column.getName().toLowerCase(Locale.ROOT));
        }
        if (!inPlace && !outputs.add(out.toLowerCase(Locale.ROOT))) {
            throw paramError(node, "SPLIT_OUTPUT_DUPLICATE",
                    "拆分字段为多行输出字段重名：" + out);
        }
        if (inPlace) {
            outputs.add(out.toLowerCase(Locale.ROOT));
        }
        if (positionOutput != null && !positionOutput.isEmpty()) {
            String pos = requireOutputName(node, positionOutput, "SPLIT_OUTPUT_INVALID",
                    "拆分字段为多行序号列");
            if (!outputs.add(pos.toLowerCase(Locale.ROOT))) {
                throw paramError(node, "SPLIT_OUTPUT_DUPLICATE",
                        "拆分字段为多行序号列重名：" + pos);
            }
        }
    }

    private SqlBuildResult buildSplitFieldsToRows(DagNode node, Dag dag, long flowId,
                                                  Set<String> missing) {
        DagNode up = dag.firstUpstream(node.id());
        String upTable = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
        if (up == null) {
            missing.add(node.id() + ":no-upstream");
        }
        String alias = Identifiers.requireAlias(node.text("alias", "a"), "a");
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;
        List<OutputColumn> upCols = up == null ? new ArrayList<>()
                : outputColumns(up, dag, flowId, missing, 0);
        String field = node.text("field", "").trim();
        OutputColumn sourceColumn = findColumn(upCols, field);
        String delimiter = node.text("delimiter", null);
        boolean keepOriginal = node.boolValue("keepOriginal", true);
        boolean trim = node.boolValue("trim", true);
        boolean dropEmpty = node.boolValue("dropEmpty", false);
        String positionOutput = node.text("positionOutput", "").trim();
        SplitRowsPlan plan = planSplitRows(node, upCols, sourceColumn, positionOutput);
        validateSplitRows(node, upCols, sourceColumn, delimiter, plan, keepOriginal,
                positionOutput);

        boolean inPlace = plan.inPlace;
        String output = plan.output;
        Set<String> taken = new LinkedHashSet<>();
        String lvAlias = uniqueAlias(upCols, "__dm_lv", taken);
        String posAlias = uniqueAlias(upCols, "__dm_pos", taken);
        String valAlias = uniqueAlias(upCols, "__dm_val", taken);

        String ref = Identifiers.ref(alias, sourceColumn.getName(), q);
        // 显式 STRING 类型：ARRAY(NULL) 在 2.1.x 无法推断数组元素类型。
        String arrayExpr = "IF(" + ref + " IS NULL OR " + ref + " = '', ARRAY(CAST(NULL AS STRING)), "
                + "SPLIT_BY_STRING(" + ref + ", " + stringLiteral(delimiter) + "))";
        String valueExpr = trim
                ? "TRIM(" + Identifiers.quote(valAlias, q) + ")"
                : Identifiers.quote(valAlias, q);

        List<String> selects = new ArrayList<>();
        for (OutputColumn column : upCols) {
            if (column.getName().equals(sourceColumn.getName())) {
                if (inPlace) {
                    selects.add(valueExpr + " AS " + Identifiers.quote(output, q));
                } else if (keepOriginal) {
                    selects.add(Identifiers.ref(alias, column.getName(), q));
                }
                continue;
            }
            selects.add(Identifiers.ref(alias, column.getName(), q));
        }
        if (!inPlace) {
            selects.add(valueExpr + " AS " + Identifiers.quote(output, q));
        }
        if (!positionOutput.isEmpty()) {
            selects.add("(" + Identifiers.quote(posAlias, q) + " + 1) AS "
                    + Identifiers.quote(positionOutput, q));
        }

        StringBuilder sql = new StringBuilder("SELECT\n  ")
                .append(String.join(",\n  ", selects))
                .append("\nFROM ").append(upTable).append(" AS ")
                .append(Identifiers.quote(alias, q))
                .append("\nLATERAL VIEW posexplode(").append(arrayExpr).append(") ")
                .append(Identifiers.quote(lvAlias, q)).append(" AS ")
                .append(Identifiers.quote(posAlias, q)).append(", ")
                .append(Identifiers.quote(valAlias, q));
        if (dropEmpty) {
            sql.append("\nWHERE ").append(valueExpr).append(" IS NOT NULL AND ")
                    .append(valueExpr).append(" <> ''");
        }
        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql.toString());
        r.setDisplaySql(sql.toString());
        return r;
    }

    // ------------------------------------------------------- value mapper

    private static final Set<String> VALUE_UNMATCHED = new LinkedHashSet<>(
            java.util.Arrays.asList("KEEP", "VALUE", "NULL"));

    private static final class ValueMapping {
        final String from;
        final String to;

        ValueMapping(String from, String to) {
            this.from = from;
            this.to = to;
        }
    }

    private static final class ValueRule {
        final String field;
        final String output;
        final String unmatched;
        final String unmatchedValue;
        final List<ValueMapping> mappings;
        final String comment;

        ValueRule(String field, String output, String unmatched, String unmatchedValue,
                  List<ValueMapping> mappings, String comment) {
            this.field = field;
            this.output = output;
            this.unmatched = unmatched;
            this.unmatchedValue = unmatchedValue;
            this.mappings = mappings;
            this.comment = comment;
        }

        boolean inPlace(String columnName) {
            return output.isEmpty() || output.equalsIgnoreCase(columnName);
        }
    }

    private List<ValueRule> parseValueRules(DagNode node) {
        List<ValueRule> rules = new ArrayList<>();
        JsonNode arr = node.array("rules");
        if (arr == null) {
            return rules;
        }
        for (JsonNode r : arr) {
            List<ValueMapping> mappings = new ArrayList<>();
            JsonNode list = r.get("mappings");
            if (list != null && list.isArray()) {
                for (JsonNode m : list) {
                    mappings.add(new ValueMapping(
                            m.hasNonNull("from") ? m.get("from").asText() : null,
                            m.hasNonNull("to") ? m.get("to").asText() : ""));
                }
            }
            String unmatched = r.path("unmatched").asText("").trim().toUpperCase(Locale.ROOT);
            rules.add(new ValueRule(
                    r.path("field").asText("").trim(),
                    r.path("output").asText("").trim(),
                    unmatched.isEmpty() ? "KEEP" : unmatched,
                    r.hasNonNull("unmatchedValue") ? r.get("unmatchedValue").asText() : null,
                    mappings,
                    r.path("comment").asText(null)));
        }
        return rules;
    }

    private static String mappingKey(String value, boolean numeric) {
        if (value == null) {
            return "";
        }
        String v = value.trim();
        if (!numeric) {
            return value;
        }
        try {
            return new java.math.BigDecimal(v).stripTrailingZeros().toPlainString();
        } catch (NumberFormatException e) {
            return v;
        }
    }

    private static String valueLiteral(boolean numeric, String value) {
        return numeric ? value.trim() : stringLiteral(value == null ? "" : value);
    }

    private void validateValueRules(DagNode node, List<ValueRule> rules, List<OutputColumn> upCols) {
        if (upCols.isEmpty()) {
            throw paramError(node, "VALUE_MAPPER_UPSTREAM_UNKNOWN",
                    "值映射无法确定上游字段，请先配置上游节点并获取字段");
        }
        if (rules.isEmpty()) {
            throw paramError(node, "VALUE_MAPPER_RULES_EMPTY", "值映射至少需要配置一条字段规则");
        }
        Set<String> fields = new LinkedHashSet<>();
        Set<String> outputs = new LinkedHashSet<>();
        for (OutputColumn column : upCols) {
            outputs.add(column.getName().toLowerCase(Locale.ROOT));
        }
        for (ValueRule rule : rules) {
            if (rule.field.isEmpty()) {
                throw paramError(node, "VALUE_MAPPER_FIELD_MISSING", "值映射的字段不能为空");
            }
            if (!fields.add(rule.field.toLowerCase(Locale.ROOT))) {
                throw paramError(node, "VALUE_MAPPER_FIELD_DUPLICATE",
                        "同一字段只能配置一条值映射规则：" + rule.field);
            }
            OutputColumn column = findColumn(upCols, rule.field);
            if (column == null) {
                throw paramError(node, "VALUE_MAPPER_FIELD_UNKNOWN",
                        "值映射引用了不存在的字段：" + rule.field);
            }
            boolean numeric = isNumericType(column.getDorisType());
            if (!VALUE_UNMATCHED.contains(rule.unmatched)) {
                throw paramError(node, "VALUE_MAPPER_UNMATCHED_INVALID",
                        "值映射不支持的未匹配策略：" + rule.unmatched);
            }
            if ("VALUE".equals(rule.unmatched) && rule.unmatchedValue == null) {
                throw paramError(node, "VALUE_MAPPER_UNMATCHED_VALUE_MISSING",
                        "字段 " + column.getName() + " 选择「替换为指定值」时必须填写替换值");
            }
            if (numeric && "VALUE".equals(rule.unmatched)
                    && !isNumericLiteral(rule.unmatchedValue)) {
                throw paramError(node, "VALUE_MAPPER_MAPPING_NOT_NUMERIC",
                        "字段 " + column.getName() + " 的值必须是数字：" + rule.unmatchedValue);
            }
            if (rule.mappings.isEmpty()) {
                throw paramError(node, "VALUE_MAPPER_MAPPINGS_EMPTY",
                        "字段 " + column.getName() + " 至少需要一条值映射");
            }
            Set<String> seen = new LinkedHashSet<>();
            for (ValueMapping mapping : rule.mappings) {
                if (mapping.from == null || mapping.from.trim().isEmpty()) {
                    throw paramError(node, "VALUE_MAPPER_FROM_MISSING",
                            "字段 " + column.getName() + " 的映射来源值不能为空");
                }
                if (numeric && (!isNumericLiteral(mapping.from)
                        || !isNumericLiteral(mapping.to))) {
                    String bad = !isNumericLiteral(mapping.from) ? mapping.from : mapping.to;
                    throw paramError(node, "VALUE_MAPPER_MAPPING_NOT_NUMERIC",
                            "字段 " + column.getName() + " 的值必须是数字：" + bad);
                }
                if (!seen.add(mappingKey(mapping.from, numeric))) {
                    throw paramError(node, "VALUE_MAPPER_FROM_DUPLICATE",
                            "字段 " + column.getName() + " 的映射来源值重复：" + mapping.from);
                }
            }
            if (rule.inPlace(column.getName())) {
                continue;
            }
            String out = requireOutputName(node, rule.output, "VALUE_MAPPER_OUTPUT_INVALID", "值映射");
            if (!outputs.add(out.toLowerCase(Locale.ROOT))) {
                throw paramError(node, "VALUE_MAPPER_OUTPUT_DUPLICATE", "值映射输出字段重名：" + out);
            }
        }
    }

    private String valueMapperExpression(ValueRule rule, OutputColumn column, String alias,
                                         Identifiers.QuoteStyle q) {
        boolean numeric = isNumericType(column.getDorisType());
        String ref = Identifiers.ref(alias, column.getName(), q);
        StringBuilder expr = new StringBuilder("CASE");
        for (ValueMapping mapping : rule.mappings) {
            expr.append(" WHEN ").append(ref).append(" = ")
                    .append(valueLiteral(numeric, mapping.from))
                    .append(" THEN ").append(valueLiteral(numeric, mapping.to));
        }
        switch (rule.unmatched) {
            case "VALUE":
                expr.append(" ELSE ").append(valueLiteral(numeric, rule.unmatchedValue));
                break;
            case "NULL":
                expr.append(" ELSE NULL");
                break;
            default:
                expr.append(" ELSE ").append(ref);
                break;
        }
        expr.append(" END");
        return "CAST(" + expr + " AS " + column.getDorisType() + ")";
    }

    private SqlBuildResult buildValueMapper(DagNode node, Dag dag, long flowId,
                                            Set<String> missing) {
        DagNode up = dag.firstUpstream(node.id());
        String upTable = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
        if (up == null) {
            missing.add(node.id() + ":no-upstream");
        }
        String alias = Identifiers.requireAlias(node.text("alias", "a"), "a");
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;
        List<OutputColumn> upCols = up == null ? new ArrayList<>()
                : outputColumns(up, dag, flowId, missing, 0);
        List<ValueRule> rules = parseValueRules(node);
        validateValueRules(node, rules, upCols);

        List<String> selects = new ArrayList<>();
        for (OutputColumn column : upCols) {
            ValueRule rule = findValueRule(rules, column.getName());
            if (rule != null && rule.inPlace(column.getName())) {
                selects.add(valueMapperExpression(rule, column, alias, q)
                        + " AS " + Identifiers.quote(column.getName(), q));
            } else {
                selects.add(Identifiers.ref(alias, column.getName(), q));
            }
        }
        for (ValueRule rule : rules) {
            OutputColumn column = findColumn(upCols, rule.field);
            if (rule.inPlace(column.getName())) {
                continue;
            }
            selects.add(valueMapperExpression(rule, column, alias, q)
                    + " AS " + Identifiers.quote(rule.output, q));
        }

        String sql = "SELECT\n  " + String.join(",\n  ", selects)
                + "\nFROM " + upTable + " AS " + Identifiers.quote(alias, q);
        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql);
        r.setDisplaySql(sql);
        return r;
    }

    private static ValueRule findValueRule(List<ValueRule> rules, String column) {
        for (ValueRule rule : rules) {
            if (rule.field.equalsIgnoreCase(column)) {
                return rule;
            }
        }
        return null;
    }

    // -------------------------------------------------------- unique rows

    private static final Set<String> UNIQUE_MODES = new LinkedHashSet<>(
            java.util.Arrays.asList("SIMPLE", "RULE"));
    private static final Set<String> UNIQUE_DUPLICATE_OUTPUT = new LinkedHashSet<>(
            java.util.Arrays.asList("DISCARD", "TABLE"));
    private static final Set<String> DUPLICATE_TARGET_TYPES = new LinkedHashSet<>(
            java.util.Arrays.asList("DORIS", "MYSQL", "DM8", "ORACLE"));

    private static final class UniqueConfig {
        String mode;
        List<String> keyFields;
        boolean ignoreCase;
        List<SortKey> orderBy;
        String duplicateOutput;
        JsonNode duplicateTarget;
    }

    private UniqueConfig parseUnique(DagNode node) {
        UniqueConfig c = new UniqueConfig();
        String mode = node.text("mode", "SIMPLE").trim().toUpperCase(Locale.ROOT);
        c.mode = mode.isEmpty() ? "SIMPLE" : mode;
        c.keyFields = fieldNameList(node.array("keyFields"));
        c.ignoreCase = node.boolValue("ignoreCase", false);
        c.orderBy = parseSortKeys(node.array("orderBy"));
        String duplicateOutput = node.text("duplicateOutput", "DISCARD")
                .trim().toUpperCase(Locale.ROOT);
        c.duplicateOutput = duplicateOutput.isEmpty() ? "DISCARD" : duplicateOutput;
        JsonNode target = node.config().get("duplicateTarget");
        c.duplicateTarget = target != null && target.isObject() ? target : null;
        return c;
    }

    private void validateUnique(DagNode node, UniqueConfig c, List<OutputColumn> upCols) {
        if (upCols.isEmpty()) {
            throw paramError(node, "UNIQUE_ROWS_UPSTREAM_UNKNOWN",
                    "行去重无法确定上游字段，请先配置上游节点并获取字段");
        }
        if (!UNIQUE_MODES.contains(c.mode)) {
            throw paramError(node, "UNIQUE_ROWS_MODE_INVALID",
                    c.mode.isEmpty() ? "行去重的模式不能为空" : "不支持的去重模式：" + c.mode);
        }
        if (c.keyFields.isEmpty()) {
            throw paramError(node, "UNIQUE_ROWS_KEYS_EMPTY", "行去重至少需要一个去重字段");
        }
        Set<String> seen = new LinkedHashSet<>();
        for (String field : c.keyFields) {
            if (field.isEmpty()) {
                throw paramError(node, "UNIQUE_ROWS_KEYS_EMPTY", "行去重的去重字段不能为空");
            }
            if (findColumn(upCols, field) == null) {
                throw paramError(node, "UNIQUE_ROWS_FIELD_UNKNOWN",
                        "行去重引用了不存在的字段：" + field);
            }
            if (!seen.add(field.toLowerCase(Locale.ROOT))) {
                throw paramError(node, "UNIQUE_ROWS_KEY_DUPLICATE", "行去重的去重字段重复：" + field);
            }
        }
        if ("RULE".equals(c.mode)) {
            if (c.orderBy.isEmpty()) {
                throw paramError(node, "UNIQUE_ROWS_ORDER_EMPTY",
                        "按规则去重时至少需要一个排序字段");
            }
            validateSortKeys(node, c.orderBy, upCols, "行去重排序", false);
        }
        if (!UNIQUE_DUPLICATE_OUTPUT.contains(c.duplicateOutput)) {
            throw paramError(node, "UNIQUE_ROWS_DUPLICATE_OUTPUT_INVALID",
                    "不支持的重复行处理方式：" + c.duplicateOutput);
        }
        if ("TABLE".equals(c.duplicateOutput)) {
            JsonNode t = c.duplicateTarget;
            if (t == null) {
                throw paramError(node, "UNIQUE_ROWS_DUPLICATE_TARGET_MISSING",
                        "重复行写入目标表时必须配置目标数据源与表");
            }
            if (t.path("dataSourceId").asLong(0L) <= 0L) {
                throw paramError(node, "UNIQUE_ROWS_DUPLICATE_TARGET_INVALID",
                        "重复行写入目标表时必须选择目标数据源");
            }
            String table = t.path("tableName").asText("").trim();
            if (table.isEmpty()) {
                throw paramError(node, "UNIQUE_ROWS_DUPLICATE_TARGET_INVALID",
                        "重复行写入目标表时必须填写目标表名");
            }
            String writeMode = t.path("writeMode").asText("APPEND").trim().toUpperCase(Locale.ROOT);
            if (!"APPEND".equals(writeMode) && !"OVERWRITE".equals(writeMode)) {
                throw paramError(node, "UNIQUE_ROWS_DUPLICATE_TARGET_INVALID",
                        "重复行写入不支持的模式：" + writeMode);
            }
            String targetType = t.path("targetType").asText("DORIS").trim().toUpperCase(Locale.ROOT);
            if (!DUPLICATE_TARGET_TYPES.contains(targetType)) {
                throw paramError(node, "UNIQUE_ROWS_DUPLICATE_TARGET_INVALID",
                        "重复行写入不支持的目标类型：" + targetType);
            }
        }
    }

    private static boolean uniqueDistinctOptimized(UniqueConfig c, List<OutputColumn> upCols) {
        if ("TABLE".equals(c.duplicateOutput) || c.ignoreCase) {
            return false;
        }
        if (c.keyFields.size() != upCols.size()) {
            return false;
        }
        Set<String> keys = new LinkedHashSet<>();
        for (String field : c.keyFields) {
            keys.add(field.toLowerCase(Locale.ROOT));
        }
        for (OutputColumn column : upCols) {
            if (!keys.contains(column.getName().toLowerCase(Locale.ROOT))) {
                return false;
            }
        }
        return true;
    }

    /** 去重分区与排序片段，主输出与行号物化共用，避免两处规则漂移。 */
    private static final class UniqueWindow {
        final List<String> partition;
        final String order;

        UniqueWindow(List<String> partition, String order) {
            this.partition = partition;
            this.order = order;
        }
    }

    private UniqueWindow uniqueWindow(UniqueConfig c, List<OutputColumn> upCols,
                                      Identifiers.QuoteStyle q) {
        List<String> partition = new ArrayList<>();
        for (String field : c.keyFields) {
            OutputColumn column = findColumn(upCols, field);
            String ref = Identifiers.ref("a", column.getName(), q);
            if (c.ignoreCase && isStringType(column.getDorisType())) {
                partition.add("LOWER(CAST(" + ref + " AS STRING))");
            } else {
                partition.add(ref);
            }
        }
        String order;
        if ("RULE".equals(c.mode)) {
            List<String> orders = new ArrayList<>();
            for (SortKey key : c.orderBy) {
                OutputColumn column = findColumn(upCols, key.field);
                orders.add(Identifiers.ref("a", column.getName(), q) + " " + key.direction);
            }
            order = String.join(", ", orders);
        } else {
            order = "RAND()";
        }
        return new UniqueWindow(partition, order);
    }

    private static List<String> uniqueSelects(List<OutputColumn> upCols, UniqueWindow window,
                                             Identifiers.QuoteStyle q) {
        List<String> inner = new ArrayList<>();
        for (OutputColumn column : upCols) {
            inner.add(Identifiers.ref("a", column.getName(), q));
        }
        inner.add("ROW_NUMBER() OVER (PARTITION BY " + String.join(", ", window.partition)
                + " ORDER BY " + window.order + ") AS `dm_rn`");
        return inner;
    }

    private String uniqueSql(UniqueConfig c, List<OutputColumn> upCols, String upTable,
                             Identifiers.QuoteStyle q) {
        if (uniqueDistinctOptimized(c, upCols)) {
            List<String> distinct = new ArrayList<>();
            for (OutputColumn column : upCols) {
                distinct.add(Identifiers.ref("a", column.getName(), q));
            }
            return "SELECT DISTINCT\n  " + String.join(",\n  ", distinct)
                    + "\nFROM " + upTable + " AS `a`";
        }
        List<String> outer = new ArrayList<>();
        for (OutputColumn column : upCols) {
            outer.add(Identifiers.ref("t", column.getName(), q));
        }
        String body = "SELECT\n  "
                + String.join(",\n  ", uniqueSelects(upCols, uniqueWindow(c, upCols, q), q))
                + "\nFROM " + upTable + " AS `a`";
        return "SELECT\n  " + String.join(",\n  ", outer)
                + "\nFROM (\n  " + body.replace("\n", "\n  ")
                + "\n) AS `t`"
                + "\nWHERE `t`.`dm_rn` = 1";
    }

    /**
     * dm_rn 一次求值：输出上游字段 + dm_rn，物化到 __rn 中间表后主输出与重复流共用，
     * 避免两条流各自重算 RAND() 导致保留集与重复集不互补。
     */
    private String uniqueNumberedSql(UniqueConfig c, List<OutputColumn> upCols, String upTable,
                                     Identifiers.QuoteStyle q) {
        return "SELECT\n  "
                + String.join(",\n  ", uniqueSelects(upCols, uniqueWindow(c, upCols, q), q))
                + "\nFROM " + upTable + " AS `a`";
    }

    private SqlBuildResult buildUniqueRows(DagNode node, Dag dag, long flowId,
                                           Set<String> missing) {
        DagNode up = dag.firstUpstream(node.id());
        String upTable = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
        if (up == null) {
            missing.add(node.id() + ":no-upstream");
        }
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;
        List<OutputColumn> upCols = up == null ? new ArrayList<>()
                : outputColumns(up, dag, flowId, missing, 0);
        UniqueConfig config = parseUnique(node);
        validateUnique(node, config, upCols);

        String sql = uniqueSql(config, upCols, upTable, q);
        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql);
        r.setDisplaySql(sql);
        return r;
    }

    private DagNode requireUniqueNode(JsonNode dagJson, String nodeId) {
        Dag dag = Dag.parse(dagJson);
        DagNode node = dag.node(nodeId);
        if (node == null || !"unique_rows".equals(node.type())) {
            throw new BizException(ErrorCode.DAG_INVALID, "节点不是行去重节点：" + nodeId,
                    java.util.Collections.singletonMap("nodeId", nodeId));
        }
        return node;
    }

    /**
     * 行去重 TABLE 分流：一次求值 ROW_NUMBER()，输出上游字段 + dm_rn，供物化到 __rn 中间表。
     * 返回的 outputColumns 末尾为 dm_rn（BIGINT），仅用于物化，不得写入下游或重复目标表。
     */
    public SqlBuildResult buildUniqueRowsNumbered(JsonNode dagJson, long flowId, String nodeId) {
        DagNode node = requireUniqueNode(dagJson, nodeId);
        Dag dag = Dag.parse(dagJson);
        Set<String> missing = new LinkedHashSet<>();
        DagNode up = dag.firstUpstream(node.id());
        String upTable = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;
        List<OutputColumn> upCols = up == null ? new ArrayList<>()
                : outputColumns(up, dag, flowId, missing, 0);
        UniqueConfig config = parseUnique(node);
        validateUnique(node, config, upCols);
        String sql = uniqueNumberedSql(config, upCols, upTable, q);
        SqlBuildResult r = new SqlBuildResult();
        r.setNodeId(node.id());
        r.setNodeType(node.type());
        r.setSql(sql);
        r.setDisplaySql(sql);
        List<OutputColumn> columns = new ArrayList<>(upCols);
        columns.add(new OutputColumn("dm_rn", "BIGINT"));
        r.setOutputColumns(columns);
        return r;
    }

    /**
     * 从已物化的 dm_rn 表分流：主输出取 dm_rn = 1，重复流取 dm_rn &gt; 1。
     * 两条流不重算 RAND()，天然互补；输出列只含上游字段。
     */
    public SqlBuildResult buildUniqueRowsFromNumbered(JsonNode dagJson, long flowId, String nodeId,
                                                      String rnTable, boolean duplicatesOnly) {
        DagNode node = requireUniqueNode(dagJson, nodeId);
        Dag dag = Dag.parse(dagJson);
        Set<String> missing = new LinkedHashSet<>();
        DagNode up = dag.firstUpstream(node.id());
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;
        List<OutputColumn> upCols = up == null ? new ArrayList<>()
                : outputColumns(up, dag, flowId, missing, 0);
        UniqueConfig config = parseUnique(node);
        validateUnique(node, config, upCols);
        List<String> selects = new ArrayList<>();
        for (OutputColumn column : upCols) {
            selects.add(Identifiers.ref("t", column.getName(), q));
        }
        String sql = "SELECT\n  " + String.join(",\n  ", selects)
                + "\nFROM " + Identifiers.quote(rnTable, q) + " AS `t`"
                + "\nWHERE `t`.`dm_rn` " + (duplicatesOnly ? "> 1" : "= 1");
        SqlBuildResult r = new SqlBuildResult();
        r.setNodeId(node.id());
        r.setNodeType(node.type());
        r.setSql(sql);
        r.setDisplaySql(sql);
        r.setOutputColumns(upCols);
        return r;
    }

    // ----------------------------------------------------- columns to rows

    private static final Set<String> C2R_VALUE_TYPES = new LinkedHashSet<>(
            java.util.Arrays.asList("STRING", "DOUBLE", "BIGINT"));

    private static final class ValueFieldSpec {
        final String field;
        final String label;

        ValueFieldSpec(String field, String label) {
            this.field = field;
            this.label = label;
        }
    }

    private static final class ColumnsToRowsConfig {
        List<String> keepFields;
        List<ValueFieldSpec> valueFields;
        String nameOutput;
        String valueOutput;
        String valueType;
        String nameComment;
        String valueComment;
        boolean skipNull;
    }

    private ColumnsToRowsConfig parseColumnsToRows(DagNode node) {
        ColumnsToRowsConfig c = new ColumnsToRowsConfig();
        c.keepFields = fieldNameList(node.array("keepFields"));
        c.valueFields = new ArrayList<>();
        JsonNode arr = node.array("valueFields");
        if (arr != null) {
            for (JsonNode v : arr) {
                if (v.isObject()) {
                    String field = v.path("field").asText("").trim();
                    String label = v.path("label").asText("").trim();
                    c.valueFields.add(new ValueFieldSpec(field, label.isEmpty() ? field : label));
                } else {
                    String field = v.asText("").trim();
                    c.valueFields.add(new ValueFieldSpec(field, field));
                }
            }
        }
        // 名称列/值列不再静默回填默认值：空值由校验阶段报错，默认值由前端 defaultConfig 提供。
        c.nameOutput = node.text("nameOutput", "").trim();
        c.valueOutput = node.text("valueOutput", "").trim();
        String valueType = node.text("valueType", "STRING").trim().toUpperCase(Locale.ROOT);
        c.valueType = valueType.isEmpty() ? "STRING" : valueType;
        c.nameComment = node.text("nameComment", null);
        c.valueComment = node.text("valueComment", null);
        c.skipNull = node.boolValue("skipNull", false);
        return c;
    }

    private void validateColumnsToRows(DagNode node, ColumnsToRowsConfig c,
                                       List<OutputColumn> upCols) {
        if (upCols.isEmpty()) {
            throw paramError(node, "COLUMNS_TO_ROWS_UPSTREAM_UNKNOWN",
                    "列转行无法确定上游字段，请先配置上游节点并获取字段");
        }
        if (c.valueFields.isEmpty()) {
            throw paramError(node, "COLUMNS_TO_ROWS_VALUE_FIELDS_EMPTY",
                    "列转行至少需要一个值字段");
        }
        Set<String> keep = new LinkedHashSet<>();
        for (String field : c.keepFields) {
            if (field.isEmpty() || findColumn(upCols, field) == null) {
                throw paramError(node, "COLUMNS_TO_ROWS_FIELD_UNKNOWN",
                        "列转行保留了不存在的字段：" + field);
            }
            if (!keep.add(field.toLowerCase(Locale.ROOT))) {
                throw paramError(node, "COLUMNS_TO_ROWS_FIELD_DUPLICATE",
                        "列转行的保留字段重复：" + field);
            }
        }
        if (!C2R_VALUE_TYPES.contains(c.valueType)) {
            throw paramError(node, "COLUMNS_TO_ROWS_VALUE_TYPE_INVALID",
                    "列转行不支持的值类型：" + c.valueType);
        }
        Set<String> valueSeen = new LinkedHashSet<>();
        for (ValueFieldSpec spec : c.valueFields) {
            if (spec.field.isEmpty()) {
                throw paramError(node, "COLUMNS_TO_ROWS_VALUE_FIELDS_EMPTY",
                        "列转行的值字段不能为空");
            }
            OutputColumn column = findColumn(upCols, spec.field);
            if (column == null) {
                throw paramError(node, "COLUMNS_TO_ROWS_FIELD_UNKNOWN",
                        "列转行引用了不存在的字段：" + spec.field);
            }
            if (!valueSeen.add((spec.field + " " + spec.label).toLowerCase(Locale.ROOT))) {
                throw paramError(node, "COLUMNS_TO_ROWS_VALUE_FIELD_DUPLICATE",
                        "列转行的值字段重复：" + spec.field);
            }
            if (!"STRING".equals(c.valueType) && !isNumericType(column.getDorisType())) {
                throw paramError(node, "COLUMNS_TO_ROWS_VALUE_TYPE_UNSUPPORTED",
                        "值类型为 " + c.valueType + " 时，字段 " + column.getName()
                                + " 必须是数字类型");
            }
        }
        if (c.nameOutput.isEmpty()) {
            throw paramError(node, "COLUMNS_TO_ROWS_OUTPUT_EMPTY",
                    "名称列名不能为空");
        }
        if (c.valueOutput.isEmpty()) {
            throw paramError(node, "COLUMNS_TO_ROWS_OUTPUT_EMPTY",
                    "值列名不能为空");
        }
        String nameOutput = requireOutputName(node, c.nameOutput,
                "COLUMNS_TO_ROWS_OUTPUT_INVALID", "列转行名称列");
        String valueOutput = requireOutputName(node, c.valueOutput,
                "COLUMNS_TO_ROWS_OUTPUT_INVALID", "列转行值列");
        if (nameOutput.equalsIgnoreCase(valueOutput)) {
            throw paramError(node, "COLUMNS_TO_ROWS_OUTPUT_DUPLICATE",
                    "列转行的名称列与值列不能重名");
        }
        for (String output : java.util.Arrays.asList(nameOutput, valueOutput)) {
            if (keep.contains(output.toLowerCase(Locale.ROOT))) {
                throw paramError(node, "COLUMNS_TO_ROWS_OUTPUT_DUPLICATE",
                        "列转行输出字段与保留字段重名：" + output);
            }
        }
    }

    private List<OutputColumn> columnsToRowsOutputs(List<OutputColumn> upCols,
                                                    ColumnsToRowsConfig c) {
        List<OutputColumn> result = new ArrayList<>();
        for (OutputColumn column : upCols) {
            if (containsColumnName(c.keepFields, column.getName())) {
                result.add(column);
            }
        }
        result.add(new OutputColumn(c.nameOutput, "STRING",
                resolveComment(c.nameComment, null, c.nameOutput)));
        result.add(new OutputColumn(c.valueOutput, c.valueType,
                resolveComment(c.valueComment, null, c.valueOutput)));
        return result;
    }

    private static boolean containsColumnName(List<String> names, String name) {
        for (String n : names) {
            if (n.equalsIgnoreCase(name)) {
                return true;
            }
        }
        return false;
    }

    private SqlBuildResult buildColumnsToRows(DagNode node, Dag dag, long flowId,
                                              Set<String> missing) {
        DagNode up = dag.firstUpstream(node.id());
        String upTable = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
        if (up == null) {
            missing.add(node.id() + ":no-upstream");
        }
        String alias = Identifiers.requireAlias(node.text("alias", "a"), "a");
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;
        List<OutputColumn> upCols = up == null ? new ArrayList<>()
                : outputColumns(up, dag, flowId, missing, 0);
        ColumnsToRowsConfig config = parseColumnsToRows(node);
        validateColumnsToRows(node, config, upCols);

        if (legacyDoris()) {
            return buildColumnsToRowsUnion(upTable, alias, upCols, config, q);
        }

        List<String> selects = new ArrayList<>();
        for (OutputColumn keep : upCols) {
            if (containsColumnName(config.keepFields, keep.getName())) {
                selects.add(Identifiers.ref(alias, keep.getName(), q));
            }
        }
        selects.add("`dm_u`.tag AS " + Identifiers.quote(config.nameOutput, q));
        selects.add("CAST(`dm_u`.val AS " + config.valueType + ") AS "
                + Identifiers.quote(config.valueOutput, q));

        List<String> labels = new ArrayList<>();
        List<String> values = new ArrayList<>();
        for (ValueFieldSpec spec : config.valueFields) {
            OutputColumn column = findColumn(upCols, spec.field);
            labels.add(stringLiteral(spec.label));
            values.add("CAST(" + Identifiers.ref(alias, column.getName(), q) + " AS STRING)");
        }
        StringBuilder sql = new StringBuilder("SELECT\n  ")
                .append(String.join(",\n  ", selects))
                .append("\nFROM ").append(upTable).append(" AS ")
                .append(Identifiers.quote(alias, q))
                .append("\nLEFT JOIN UNNEST(\n  ARRAY(").append(String.join(", ", labels))
                .append("),\n  ARRAY(").append(String.join(", ", values))
                .append(")\n) AS `dm_u`(tag, val) ON TRUE");
        if (config.skipNull) {
            sql.append("\nWHERE `dm_u`.val IS NOT NULL");
        }
        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql.toString());
        r.setDisplaySql(sql.toString());
        return r;
    }

    /**
     * Doris 2.1.x 不支持多数组 UNNEST(arr1, arr2) AS t(a,b)，
     * 改用每个值字段一个 SELECT 的 UNION ALL，语义与 4.x 的 UNNEST 展开一致。
     */
    private SqlBuildResult buildColumnsToRowsUnion(String upTable, String alias,
                                                   List<OutputColumn> upCols,
                                                   ColumnsToRowsConfig config,
                                                   Identifiers.QuoteStyle q) {
        List<String> keepRefs = new ArrayList<>();
        for (OutputColumn keep : upCols) {
            if (containsColumnName(config.keepFields, keep.getName())) {
                keepRefs.add(Identifiers.ref(alias, keep.getName(), q));
            }
        }
        List<String> branches = new ArrayList<>();
        for (ValueFieldSpec spec : config.valueFields) {
            OutputColumn column = findColumn(upCols, spec.field);
            String colRef = Identifiers.ref(alias, column.getName(), q);
            List<String> selects = new ArrayList<>(keepRefs);
            selects.add(stringLiteral(spec.label) + " AS "
                    + Identifiers.quote(config.nameOutput, q));
            // 与 4.x 路径一致：先转 STRING 再转目标类型，NULL 保持 NULL。
            selects.add("CAST(CAST(" + colRef + " AS STRING) AS " + config.valueType
                    + ") AS " + Identifiers.quote(config.valueOutput, q));
            StringBuilder branch = new StringBuilder("SELECT\n  ")
                    .append(String.join(",\n  ", selects))
                    .append("\nFROM ").append(upTable).append(" AS ")
                    .append(Identifiers.quote(alias, q));
            if (config.skipNull) {
                branch.append("\nWHERE ").append(colRef).append(" IS NOT NULL");
            }
            branches.add(branch.toString());
        }
        String sql = String.join("\nUNION ALL\n", branches);
        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql);
        r.setDisplaySql(sql);
        return r;
    }

    // ------------------------------------------------ replace in string

    private static final class StringReplaceRule {
        final String search;
        final String replacement;
        final boolean useRegex;

        StringReplaceRule(String search, String replacement, boolean useRegex) {
            this.search = search;
            this.replacement = replacement;
            this.useRegex = useRegex;
        }
    }

    private static final class ReplaceInStringConfig {
        String field;
        String output;
        String comment;
        /** 按顺序依次作用于同一输入字段；空 search 的规则在解析时忽略。 */
        List<StringReplaceRule> rules = new ArrayList<>();
    }

    /** 新契约 rules[] 优先；旧配置只有 search/replacement/useRegex 时按单条处理。 */
    private ReplaceInStringConfig parseReplaceInString(DagNode node) {
        ReplaceInStringConfig c = new ReplaceInStringConfig();
        c.field = node.text("field", "").trim();
        c.output = node.text("output", "").trim();
        c.comment = node.text("comment", null);
        JsonNode rules = node.array("rules");
        if (rules != null) {
            for (JsonNode rule : rules) {
                String search = rule.path("search").asText("");
                if (search.isEmpty()) {
                    continue;
                }
                c.rules.add(new StringReplaceRule(search,
                        rule.path("replacement").asText(""),
                        rule.path("useRegex").asBoolean(false)));
            }
        } else {
            String search = node.text("search", "");
            if (!search.isEmpty()) {
                c.rules.add(new StringReplaceRule(search, node.text("replacement", ""),
                        node.boolValue("useRegex", false)));
            }
        }
        return c;
    }

    /** 输出为空或与输入字段同名（忽略大小写）即原地替换。 */
    private static boolean replaceInPlace(ReplaceInStringConfig c, OutputColumn column) {
        return c.output.isEmpty() || c.output.equalsIgnoreCase(column.getName());
    }

    private void validateReplaceInString(DagNode node, ReplaceInStringConfig c,
                                         List<OutputColumn> upCols) {
        if (upCols.isEmpty()) {
            throw paramError(node, "REPLACE_IN_STRING_UPSTREAM_UNKNOWN",
                    "替换字符串无法确定上游字段，请先配置上游节点并获取字段");
        }
        if (c.field.isEmpty()) {
            throw paramError(node, "REPLACE_IN_STRING_FIELD_MISSING",
                    "替换字符串的输入字段不能为空");
        }
        OutputColumn column = findColumn(upCols, c.field);
        if (column == null) {
            throw paramError(node, "REPLACE_IN_STRING_FIELD_UNKNOWN",
                    "替换字符串引用了不存在的字段：" + c.field);
        }
        if (!isStringType(column.getDorisType())) {
            throw paramError(node, "REPLACE_IN_STRING_FIELD_NOT_STRING",
                    "替换字符串的输入字段必须是字符串类型：" + column.getName()
                            + "（" + column.getDorisType() + "）");
        }
        if (c.rules.isEmpty()) {
            throw paramError(node, "REPLACE_IN_STRING_SEARCH_EMPTY",
                    "替换字符串至少需要一条查找内容非空的规则");
        }
        for (StringReplaceRule rule : c.rules) {
            if (rule.useRegex) {
                try {
                    java.util.regex.Pattern.compile(rule.search);
                } catch (java.util.regex.PatternSyntaxException e) {
                    throw paramError(node, "REPLACE_IN_STRING_REGEX_INVALID",
                            "替换字符串的正则表达式不合法（字段 " + column.getName() + "）："
                                    + e.getDescription());
                }
            }
        }
        if (!replaceInPlace(c, column)) {
            String out = requireOutputName(node, c.output,
                    "REPLACE_IN_STRING_OUTPUT_INVALID", "替换字符串");
            if (findColumn(upCols, out) != null) {
                throw paramError(node, "REPLACE_IN_STRING_OUTPUT_DUPLICATE",
                        "替换字符串输出字段与上游字段重名：" + out);
            }
        }
    }

    private static String replaceInStringExpression(ReplaceInStringConfig c, OutputColumn column,
                                                    String alias, Identifiers.QuoteStyle q) {
        String expr = Identifiers.ref(alias, column.getName(), q);
        for (StringReplaceRule rule : c.rules) {
            String function = rule.useRegex ? "REGEXP_REPLACE" : "REPLACE";
            String replacement = rule.useRegex
                    ? regexReplacement(rule.replacement) : rule.replacement;
            expr = "CASE WHEN " + expr + " IS NULL THEN NULL ELSE " + function + "(" + expr
                    + ", " + escapedStringLiteral(rule.search) + ", "
                    + escapedStringLiteral(replacement) + ") END";
        }
        return "CAST(" + expr + " AS STRING)";
    }

    /** 契约里用户按 $1 / ${1} 引用分组，Doris REGEXP_REPLACE 用 \1。 */
    static String regexReplacement(String replacement) {
        if (replacement == null || replacement.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder(replacement.length());
        int i = 0;
        while (i < replacement.length()) {
            char ch = replacement.charAt(i);
            if (ch == '$' && i + 1 < replacement.length()) {
                int j = i + 1;
                boolean braced = replacement.charAt(j) == '{';
                if (braced) {
                    j++;
                }
                int digitStart = j;
                while (j < replacement.length() && Character.isDigit(replacement.charAt(j))) {
                    j++;
                }
                if (j > digitStart && (!braced || (j < replacement.length()
                        && replacement.charAt(j) == '}'))) {
                    String group = replacement.substring(digitStart, j);
                    sb.append('\\').append(group);
                    i = braced ? j + 1 : j;
                    continue;
                }
            }
            sb.append(ch);
            i++;
        }
        return sb.toString();
    }

    private SqlBuildResult buildReplaceInString(DagNode node, Dag dag, long flowId,
                                                Set<String> missing) {
        DagNode up = dag.firstUpstream(node.id());
        String upTable = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
        if (up == null) {
            missing.add(node.id() + ":no-upstream");
        }
        String alias = Identifiers.requireAlias(node.text("alias", "a"), "a");
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;
        List<OutputColumn> upCols = up == null ? new ArrayList<>()
                : outputColumns(up, dag, flowId, missing, 0);
        ReplaceInStringConfig config = parseReplaceInString(node);
        validateReplaceInString(node, config, upCols);

        OutputColumn column = findColumn(upCols, config.field);
        boolean inPlace = replaceInPlace(config, column);
        String expression = replaceInStringExpression(config, column, alias, q);
        List<String> selects = new ArrayList<>();
        for (OutputColumn c : upCols) {
            if (inPlace && c.getName().equals(column.getName())) {
                selects.add(expression + " AS " + Identifiers.quote(column.getName(), q));
            } else {
                selects.add(Identifiers.ref(alias, c.getName(), q));
            }
        }
        if (!inPlace) {
            selects.add(expression + " AS " + Identifiers.quote(config.output, q));
        }
        String sql = "SELECT\n  " + String.join(",\n  ", selects)
                + "\nFROM " + upTable + " AS " + Identifiers.quote(alias, q);
        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql);
        r.setDisplaySql(sql);
        return r;
    }

    // ----------------------------------------------------- rows to columns

    private static final Set<String> PIVOT_AGGREGATES = new LinkedHashSet<>(
            java.util.Arrays.asList("SUM", "MAX", "MIN", "AVG", "COUNT"));

    private static final class PivotValueSpec {
        final String value;
        final String output;
        final String comment;

        PivotValueSpec(String value, String output, String comment) {
            this.value = value;
            this.output = output;
            this.comment = comment;
        }
    }

    private static final class RowsToColumnsConfig {
        List<String> groupFields;
        String pivotField;
        String valueField;
        String aggregate;
        List<PivotValueSpec> pivotValues;
    }

    private RowsToColumnsConfig parseRowsToColumns(DagNode node) {
        RowsToColumnsConfig c = new RowsToColumnsConfig();
        c.groupFields = fieldNameList(node.array("groupFields"));
        c.pivotField = node.text("pivotField", "").trim();
        c.valueField = node.text("valueField", "").trim();
        String aggregate = node.text("aggregate", "").trim().toUpperCase(Locale.ROOT);
        c.aggregate = aggregate;
        c.pivotValues = new ArrayList<>();
        JsonNode arr = node.array("pivotValues");
        if (arr != null) {
            for (JsonNode v : arr) {
                c.pivotValues.add(new PivotValueSpec(
                        v.hasNonNull("value") ? v.get("value").asText() : null,
                        v.path("output").asText("").trim(),
                        v.path("comment").asText(null)));
            }
        }
        return c;
    }

    private void validateRowsToColumns(DagNode node, RowsToColumnsConfig c,
                                       List<OutputColumn> upCols) {
        if (upCols.isEmpty()) {
            throw paramError(node, "ROWS_TO_COLUMNS_UPSTREAM_UNKNOWN",
                    "行转列无法确定上游字段，请先配置上游节点并获取字段");
        }
        if (c.groupFields.isEmpty()) {
            throw paramError(node, "ROWS_TO_COLUMNS_GROUP_EMPTY",
                    "行转列至少需要一个分组字段");
        }
        Set<String> groups = new LinkedHashSet<>();
        for (String field : c.groupFields) {
            if (field.isEmpty() || findColumn(upCols, field) == null) {
                throw paramError(node, "ROWS_TO_COLUMNS_FIELD_UNKNOWN",
                        "行转列引用了不存在的分组字段：" + field);
            }
            if (!groups.add(field.toLowerCase(Locale.ROOT))) {
                throw paramError(node, "ROWS_TO_COLUMNS_GROUP_DUPLICATE",
                        "行转列的分组字段重复：" + field);
            }
        }
        OutputColumn pivot = c.pivotField.isEmpty() ? null : findColumn(upCols, c.pivotField);
        if (pivot == null) {
            throw paramError(node, "ROWS_TO_COLUMNS_PIVOT_FIELD_UNKNOWN",
                    c.pivotField.isEmpty() ? "行转列的透视字段不能为空"
                            : "行转列引用了不存在的透视字段：" + c.pivotField);
        }
        OutputColumn value = c.valueField.isEmpty() ? null : findColumn(upCols, c.valueField);
        if (value == null) {
            throw paramError(node, "ROWS_TO_COLUMNS_VALUE_FIELD_UNKNOWN",
                    c.valueField.isEmpty() ? "行转列的值字段不能为空"
                            : "行转列引用了不存在的值字段：" + c.valueField);
        }
        if (groups.contains(c.pivotField.toLowerCase(Locale.ROOT))
                || groups.contains(c.valueField.toLowerCase(Locale.ROOT))) {
            throw paramError(node, "ROWS_TO_COLUMNS_FIELD_CONFLICT",
                    "行转列的透视字段与值字段不能同时作为分组字段");
        }
        if (pivot.getName().equalsIgnoreCase(value.getName())) {
            throw paramError(node, "ROWS_TO_COLUMNS_FIELD_CONFLICT",
                    "行转列的透视字段与值字段不能相同：" + pivot.getName());
        }
        if (!PIVOT_AGGREGATES.contains(c.aggregate)) {
            throw paramError(node, "ROWS_TO_COLUMNS_AGGREGATE_INVALID",
                    c.aggregate.isEmpty() ? "行转列的聚合方式不能为空"
                            : "不支持的聚合方式：" + c.aggregate);
        }
        if (c.pivotValues.isEmpty()) {
            throw paramError(node, "ROWS_TO_COLUMNS_VALUES_EMPTY",
                    "行转列至少需要一个透视值");
        }
        boolean numeric = isNumericType(pivot.getDorisType());
        Set<String> outputs = new LinkedHashSet<>();
        int index = 0;
        for (PivotValueSpec spec : c.pivotValues) {
            index++;
            if (spec.value == null || spec.value.trim().isEmpty()) {
                throw paramError(node, "ROWS_TO_COLUMNS_VALUE_EMPTY",
                        "第 " + index + " 个透视值不能为空");
            }
            if (numeric && !isNumericLiteral(spec.value)) {
                throw paramError(node, "ROWS_TO_COLUMNS_VALUE_INVALID",
                        "透视字段 " + pivot.getName() + " 是数字类型，透视值必须是数字："
                                + spec.value);
            }
            if (spec.output.isEmpty()) {
                throw paramError(node, "ROWS_TO_COLUMNS_OUTPUT_EMPTY",
                        "第 " + index + " 个透视列的输出名不能为空");
            }
            String out = requireOutputName(node, spec.output, "ROWS_TO_COLUMNS_OUTPUT_INVALID",
                    "行转列");
            if (!outputs.add(out.toLowerCase(Locale.ROOT))) {
                throw paramError(node, "ROWS_TO_COLUMNS_OUTPUT_DUPLICATE",
                        "行转列输出字段重名：" + out);
            }
            if (groups.contains(out.toLowerCase(Locale.ROOT))) {
                throw paramError(node, "ROWS_TO_COLUMNS_OUTPUT_DUPLICATE",
                        "行转列输出字段与分组字段重名：" + out);
            }
        }
    }

    private static String pivotOutputType(String aggregate, String valueType) {
        switch (aggregate) {
            case "COUNT":
                return "BIGINT";
            case "AVG":
                return "DOUBLE";
            case "SUM":
                return numericOrDouble(valueType);
            default:
                return valueType;
        }
    }

    private List<OutputColumn> rowsToColumnsOutputs(List<OutputColumn> upCols,
                                                    RowsToColumnsConfig c) {
        List<OutputColumn> result = new ArrayList<>();
        for (String field : c.groupFields) {
            OutputColumn column = findColumn(upCols, field);
            result.add(new OutputColumn(column.getName(), column.getDorisType(),
                    column.getComment()));
        }
        OutputColumn value = findColumn(upCols, c.valueField);
        for (PivotValueSpec spec : c.pivotValues) {
            result.add(new OutputColumn(spec.output,
                    pivotOutputType(c.aggregate, value.getDorisType()),
                    resolveComment(spec.comment, null, spec.output)));
        }
        return result;
    }

    private SqlBuildResult buildRowsToColumns(DagNode node, Dag dag, long flowId,
                                              Set<String> missing) {
        DagNode up = dag.firstUpstream(node.id());
        String upTable = up == null ? "<missing_upstream>" : tableOf(up, dag, flowId, missing);
        if (up == null) {
            missing.add(node.id() + ":no-upstream");
        }
        String alias = Identifiers.requireAlias(node.text("alias", "a"), "a");
        Identifiers.QuoteStyle q = Identifiers.QuoteStyle.BACKTICK;
        List<OutputColumn> upCols = up == null ? new ArrayList<>()
                : outputColumns(up, dag, flowId, missing, 0);
        RowsToColumnsConfig config = parseRowsToColumns(node);
        validateRowsToColumns(node, config, upCols);

        OutputColumn pivot = findColumn(upCols, config.pivotField);
        boolean numericPivot = isNumericType(pivot.getDorisType());
        List<String> selects = new ArrayList<>();
        List<String> groupRefs = new ArrayList<>();
        for (String field : config.groupFields) {
            OutputColumn column = findColumn(upCols, field);
            String ref = Identifiers.ref(alias, column.getName(), q);
            selects.add(ref);
            groupRefs.add(ref);
        }
        String valueRef = Identifiers.ref(alias,
                findColumn(upCols, config.valueField).getName(), q);
        String pivotRef = Identifiers.ref(alias, pivot.getName(), q);
        for (PivotValueSpec spec : config.pivotValues) {
            String literal = numericPivot ? spec.value.trim() : stringLiteral(spec.value);
            selects.add(config.aggregate + "(CASE WHEN " + pivotRef + " = " + literal
                    + " THEN " + valueRef + " END) AS " + Identifiers.quote(spec.output, q));
        }
        String sql = "SELECT\n  " + String.join(",\n  ", selects)
                + "\nFROM " + upTable + " AS " + Identifiers.quote(alias, q)
                + "\nGROUP BY " + String.join(", ", groupRefs);
        SqlBuildResult r = new SqlBuildResult();
        r.setSql(sql);
        r.setDisplaySql(sql);
        return r;
    }

    private static String requireOutputName(DagNode node, String raw, String reason, String label) {
        try {
            return Identifiers.requireField(raw);
        } catch (BizException e) {
            throw paramError(node, reason, label + "输出字段名不合法：" + raw);
        }
    }

    private static BizException paramError(DagNode node, String reason, String message) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("nodeId", node.id());
        data.put("reason", reason);
        return new BizException(ErrorCode.PARAM_ERROR, message, data);
    }

    // ------------------------------------------------------- output columns

    private List<OutputColumn> outputColumns(DagNode node, Dag dag, long flowId,
                                             Set<String> missing, int depth) {
        if (depth > MAX_DEPTH) {
            return new ArrayList<>();
        }
        switch (node.type()) {
            case "source":
                return sourceColumns(node);
            case "filter": {
                DagNode up = dag.firstUpstream(node.id());
                List<OutputColumn> upCols = up == null ? new ArrayList<>()
                        : outputColumns(up, dag, flowId, missing, depth + 1);
                boolean passthrough = node.boolValue("passthrough", node.boolValue("keepAll", false));
                JsonNode selects = node.array("select");
                if (passthrough || selects == null) {
                    return upCols;
                }
                List<OutputColumn> result = new ArrayList<>();
                for (JsonNode s : selects) {
                    if (!s.path("keep").asBoolean(false)) {
                        continue;
                    }
                    String field = s.path("field").asText("");
                    String out = s.path("alias").asText(field);
                    result.add(column(out, typeOf(upCols, field, s.path("type").asText("STRING")),
                            resolveComment(s, findColumn(upCols, field), out)));
                }
                return result.isEmpty() ? upCols : result;
            }
            case "groupby": {
                DagNode up = dag.firstUpstream(node.id());
                List<OutputColumn> upCols = up == null ? new ArrayList<>()
                        : outputColumns(up, dag, flowId, missing, depth + 1);
                List<OutputColumn> result = new ArrayList<>();
                JsonNode groups = node.array("groupBy");
                if (groups == null) {
                    groups = node.array("groups");
                }
                if (groups != null) {
                    for (JsonNode g : groups) {
                        String field = g.path("field").asText("");
                        String out = g.path("alias").asText(field);
                        result.add(column(out, typeOf(upCols, field, g.path("type").asText("STRING")),
                                resolveComment(g, findColumn(upCols, field), out)));
                    }
                }
                JsonNode aggregates = node.array("aggregates");
                if (aggregates != null) {
                    for (JsonNode a : aggregates) {
                        String fn = a.path("fn").asText(a.path("func").asText("")).toUpperCase(Locale.ROOT);
                        String field = a.path("field").asText("");
                        String out = a.path("alias").asText(fn.toLowerCase(Locale.ROOT) + "_" + field);
                        String type;
                        if ("COUNT".equals(fn) || "COUNT_DISTINCT".equals(fn)) {
                            type = "BIGINT";
                        } else if ("AVG".equals(fn)) {
                            type = "DOUBLE";
                        } else if ("SUM".equals(fn)) {
                            type = numericOrDouble(typeOf(upCols, field, "DOUBLE"));
                        } else {
                            type = typeOf(upCols, field, "STRING");
                        }
                        result.add(new OutputColumn(out, type, resolveComment(a, null, out)));
                    }
                }
                return result;
            }
            case "join": {
                DagNode left = dag.upstreamByHandle(node.id(), "in-0");
                DagNode right = dag.upstreamByHandle(node.id(), "in-1");
                List<OutputColumn> leftCols = left == null ? new ArrayList<>()
                        : outputColumns(left, dag, flowId, missing, depth + 1);
                List<OutputColumn> rightCols = right == null ? new ArrayList<>()
                        : outputColumns(right, dag, flowId, missing, depth + 1);
                JsonNode projection = node.array("projection");
                if (projection == null) {
                    projection = node.array("select");
                }
                List<OutputColumn> result = new ArrayList<>();
                if (projection != null) {
                    for (JsonNode p : projection) {
                        if (!p.path("keep").asBoolean(false)) {
                            continue;
                        }
                        String side = p.path("side").asText("a");
                        String field = p.path("field").asText("");
                        String out = p.path("alias").asText(field);
                        List<OutputColumn> cols = "b".equalsIgnoreCase(side) ? rightCols : leftCols;
                        result.add(column(out, typeOf(cols, field, p.path("type").asText("STRING")),
                                resolveComment(p, findColumn(cols, field), out)));
                    }
                }
                if (!result.isEmpty()) {
                    return result;
                }
                // 无投影 / 全 keep=false：与 SQL joinProjection 的自然输出列严格一致。
                List<String> natural = naturalJoinNames(leftCols, rightCols);
                int index = 0;
                for (OutputColumn c : leftCols) {
                    result.add(new OutputColumn(natural.get(index++), c.getDorisType(), c.getComment()));
                }
                for (OutputColumn c : rightCols) {
                    result.add(new OutputColumn(natural.get(index++), c.getDorisType(), c.getComment()));
                }
                return result;
            }
            case "union": {
                JsonNode outputs = node.array("outputs");
                if (outputs == null) {
                    outputs = node.array("targets");
                }
                List<DagEdge> ins = dag.incoming(node.id());
                List<OutputColumn> firstCols = ins.isEmpty() ? new ArrayList<>()
                        : outputColumns(dag.node(ins.get(0).getSource()), dag, flowId, missing, depth + 1);
                String align = node.text("align", node.text("alignBy", "NAME"))
                        .trim().toUpperCase(Locale.ROOT);
                if ("POSITION".equals(align)) {
                    // 按位置对齐：输出列取第一个分支的列名与类型。
                    return firstCols;
                }
                List<OutputColumn> result = new ArrayList<>();
                if (outputs == null) {
                    return result;
                }
                for (JsonNode o : outputs) {
                    String name = o.path("name").asText(o.path("target").asText(""));
                    JsonNode mapping = o.has("mapping") ? o.get("mapping") : o.get("sources");
                    String src = mapping == null ? null : mapping.path("a").asText(null);
                    String srcName = src == null ? name : src;
                    result.add(column(name, typeOf(firstCols, srcName, "STRING"),
                            resolveComment(o, findColumn(firstCols, srcName), name)));
                }
                return result;
            }
            case "convert": {
                DagNode up = dag.firstUpstream(node.id());
                List<OutputColumn> upCols = up == null ? new ArrayList<>()
                        : outputColumns(up, dag, flowId, missing, depth + 1);
                List<ConvertRow> rows = parseConversions(node);
                validateConversions(node, rows, upCols);
                List<OutputColumn> result = new ArrayList<>();
                for (OutputColumn column : upCols) {
                    ConvertRow row = matchConversion(rows, column.getName());
                    if (row != null && row.remove) {
                        continue;
                    }
                    String type = row == null || row.targetType.isEmpty()
                            ? column.getDorisType() : convertOutputType(row);
                    String out = outputName(row, column.getName());
                    result.add(new OutputColumn(out, type,
                            resolveComment(row == null ? null : row.comment, column, out)));
                }
                return result;
            }
            case "calculator": {
                DagNode up = dag.firstUpstream(node.id());
                List<OutputColumn> upCols = up == null ? new ArrayList<>()
                        : outputColumns(up, dag, flowId, missing, depth + 1);
                List<CalculatorRow> rows = parseCalculations(node);
                validateCalculations(node, rows, upCols);
                List<OutputColumn> result = new ArrayList<>(upCols);
                for (CalculatorRow row : rows) {
                    CalcSpec spec = CALC_SPECS.get(row.operation);
                    String comment = row.comment == null || row.comment.trim().isEmpty()
                            ? null : row.comment.trim();
                    result.add(new OutputColumn(row.output, calculatorType(node, row, spec),
                            comment, false));
                }
                return result;
            }
            case "formula": {
                DagNode up = dag.firstUpstream(node.id());
                List<OutputColumn> upCols = up == null ? new ArrayList<>()
                        : outputColumns(up, dag, flowId, missing, depth + 1);
                List<FormulaRow> rows = parseFormulas(node);
                compileFormulas(node, rows, upCols, null, Identifiers.QuoteStyle.BACKTICK);
                List<OutputColumn> result = new ArrayList<>(upCols);
                for (FormulaRow row : rows) {
                    result.add(new OutputColumn(row.output, formulaType(node, row),
                            resolveComment(row.comment, null, row.output)));
                }
                return result;
            }
            case "replace_null": {
                DagNode up = dag.firstUpstream(node.id());
                List<OutputColumn> upCols = up == null ? new ArrayList<>()
                        : outputColumns(up, dag, flowId, missing, depth + 1);
                List<ReplaceRule> rules = parseReplaceRules(node);
                validateReplaceRules(node, rules, upCols);
                List<OutputColumn> result = new ArrayList<>();
                for (OutputColumn column : upCols) {
                    ReplaceRule rule = findReplaceRule(rules, column.getName());
                    String type = rule != null && rule.inPlace(column.getName())
                            ? replaceOutputType(rule, column) : column.getDorisType();
                    result.add(new OutputColumn(column.getName(), type, column.getComment()));
                }
                for (ReplaceRule rule : rules) {
                    OutputColumn column = findColumn(upCols, rule.field);
                    if (rule.inPlace(column.getName())) {
                        continue;
                    }
                    result.add(new OutputColumn(rule.output, replaceOutputType(rule, column),
                            resolveComment(rule.comment, column, rule.output)));
                }
                return result;
            }
            case "sort_rows": {
                DagNode up = dag.firstUpstream(node.id());
                List<OutputColumn> upCols = up == null ? new ArrayList<>()
                        : outputColumns(up, dag, flowId, missing, depth + 1);
                boolean sequenceEnabled = node.boolValue("sequenceEnabled", false);
                String sequenceOutput = node.text("sequenceOutput", "").trim();
                boolean simpleEnabled = node.boolValue("simpleEnabled", false);
                List<SortKey> keys = parseSortKeys(node.array("keys"));
                boolean groupEnabled = node.boolValue("groupEnabled", false);
                List<String> partitionBy = fieldNameList(node.array("partitionBy"));
                List<SortKey> groupOrder = parseSortKeys(node.array("groupOrderBy"));
                String groupFunction = node.text("groupFunction", "")
                        .trim().toUpperCase(Locale.ROOT);
                String groupOutput = node.text("groupOutput", "").trim();
                boolean hasFinalOrder = (simpleEnabled && !keys.isEmpty()) || groupEnabled;
                boolean emitSequence = sequenceEnabled && hasFinalOrder;
                boolean emitGroup = groupEnabled;
                validateSortRows(node, upCols, simpleEnabled, keys, groupEnabled, partitionBy,
                        groupOrder, groupFunction, groupOutput, sequenceEnabled, sequenceOutput,
                        emitSequence, emitGroup);
                List<OutputColumn> result = new ArrayList<>(upCols);
                if (emitSequence) {
                    result.add(new OutputColumn(sequenceOutput, "BIGINT",
                            resolveComment(node.text("sequenceComment", null), null,
                                    sequenceOutput)));
                }
                if (emitGroup) {
                    result.add(new OutputColumn(groupOutput, "BIGINT",
                            resolveComment(node.text("groupComment", null), null,
                                    groupOutput)));
                }
                return result;
            }
            case "split_fields": {
                DagNode up = dag.firstUpstream(node.id());
                List<OutputColumn> upCols = up == null ? new ArrayList<>()
                        : outputColumns(up, dag, flowId, missing, depth + 1);
                String field = node.text("field", "").trim();
                OutputColumn sourceColumn = findColumn(upCols, field);
                String delimiter = node.text("delimiter", null);
                List<SplitPart> parts = parseSplitParts(node);
                validateSplitFields(node, upCols, sourceColumn, delimiter, parts);
                boolean keepOriginal = node.boolValue("keepOriginal", true);
                List<OutputColumn> result = new ArrayList<>();
                for (OutputColumn column : upCols) {
                    if (column.getName().equals(sourceColumn.getName()) && !keepOriginal) {
                        continue;
                    }
                    result.add(new OutputColumn(column.getName(), column.getDorisType(),
                            column.getComment()));
                }
                for (SplitPart part : parts) {
                    result.add(new OutputColumn(part.output, "STRING",
                            resolveComment(part.comment, null, part.output)));
                }
                return result;
            }
            case "split_fields_to_rows": {
                DagNode up = dag.firstUpstream(node.id());
                List<OutputColumn> upCols = up == null ? new ArrayList<>()
                        : outputColumns(up, dag, flowId, missing, depth + 1);
                String field = node.text("field", "").trim();
                OutputColumn sourceColumn = findColumn(upCols, field);
                String delimiter = node.text("delimiter", null);
                boolean keepOriginal = node.boolValue("keepOriginal", true);
                String positionOutput = node.text("positionOutput", "").trim();
                SplitRowsPlan plan = planSplitRows(node, upCols, sourceColumn, positionOutput);
                validateSplitRows(node, upCols, sourceColumn, delimiter, plan,
                        keepOriginal, positionOutput);
                boolean inPlace = plan.inPlace;
                String output = plan.output;
                List<OutputColumn> result = new ArrayList<>();
                for (OutputColumn column : upCols) {
                    if (column.getName().equals(sourceColumn.getName())) {
                        if (inPlace) {
                            result.add(new OutputColumn(output, "STRING",
                                    resolveComment(node.text("comment", null), column, output)));
                        } else if (keepOriginal) {
                            result.add(new OutputColumn(column.getName(), column.getDorisType(),
                                    column.getComment()));
                        }
                        continue;
                    }
                    result.add(new OutputColumn(column.getName(), column.getDorisType(),
                            column.getComment()));
                }
                if (!inPlace) {
                    result.add(new OutputColumn(output, "STRING",
                            resolveComment(node.text("comment", null), sourceColumn, output)));
                }
                if (!positionOutput.isEmpty()) {
                    result.add(new OutputColumn(positionOutput, "BIGINT",
                            resolveComment(node.text("positionComment", null), null,
                                    positionOutput)));
                }
                return result;
            }
            case "value_mapper": {
                DagNode up = dag.firstUpstream(node.id());
                List<OutputColumn> upCols = up == null ? new ArrayList<>()
                        : outputColumns(up, dag, flowId, missing, depth + 1);
                List<ValueRule> rules = parseValueRules(node);
                validateValueRules(node, rules, upCols);
                List<OutputColumn> result = new ArrayList<>();
                for (OutputColumn column : upCols) {
                    ValueRule rule = findValueRule(rules, column.getName());
                    String comment = rule != null && rule.inPlace(column.getName())
                            ? resolveComment(rule.comment, column, column.getName())
                            : column.getComment();
                    result.add(new OutputColumn(column.getName(), column.getDorisType(), comment));
                }
                for (ValueRule rule : rules) {
                    OutputColumn column = findColumn(upCols, rule.field);
                    if (!rule.inPlace(column.getName())) {
                        result.add(new OutputColumn(rule.output, column.getDorisType(),
                                resolveComment(rule.comment, column, rule.output)));
                    }
                }
                return result;
            }
            case "unique_rows": {
                DagNode up = dag.firstUpstream(node.id());
                List<OutputColumn> upCols = up == null ? new ArrayList<>()
                        : outputColumns(up, dag, flowId, missing, depth + 1);
                UniqueConfig config = parseUnique(node);
                validateUnique(node, config, upCols);
                List<OutputColumn> result = new ArrayList<>();
                for (OutputColumn column : upCols) {
                    result.add(new OutputColumn(column.getName(), column.getDorisType(),
                            column.getComment()));
                }
                return result;
            }
            case "columns_to_rows": {
                DagNode up = dag.firstUpstream(node.id());
                List<OutputColumn> upCols = up == null ? new ArrayList<>()
                        : outputColumns(up, dag, flowId, missing, depth + 1);
                ColumnsToRowsConfig config = parseColumnsToRows(node);
                validateColumnsToRows(node, config, upCols);
                return columnsToRowsOutputs(upCols, config);
            }
            case "replace_in_string": {
                DagNode up = dag.firstUpstream(node.id());
                List<OutputColumn> upCols = up == null ? new ArrayList<>()
                        : outputColumns(up, dag, flowId, missing, depth + 1);
                ReplaceInStringConfig config = parseReplaceInString(node);
                validateReplaceInString(node, config, upCols);
                OutputColumn column = findColumn(upCols, config.field);
                boolean inPlace = replaceInPlace(config, column);
                List<OutputColumn> result = new ArrayList<>();
                for (OutputColumn c : upCols) {
                    if (inPlace && c.getName().equals(column.getName())) {
                        result.add(new OutputColumn(column.getName(), "STRING",
                                resolveComment(config.comment, column, column.getName())));
                    } else {
                        result.add(new OutputColumn(c.getName(), c.getDorisType(),
                                c.getComment()));
                    }
                }
                if (!inPlace) {
                    result.add(new OutputColumn(config.output, "STRING",
                            resolveComment(config.comment, column, config.output)));
                }
                return result;
            }
            case "rows_to_columns": {
                DagNode up = dag.firstUpstream(node.id());
                List<OutputColumn> upCols = up == null ? new ArrayList<>()
                        : outputColumns(up, dag, flowId, missing, depth + 1);
                RowsToColumnsConfig config = parseRowsToColumns(node);
                validateRowsToColumns(node, config, upCols);
                return rowsToColumnsOutputs(upCols, config);
            }
            case "llm": {
                DagNode up = dag.firstUpstream(node.id());
                List<OutputColumn> upCols = up == null ? new ArrayList<>()
                        : outputColumns(up, dag, flowId, missing, depth + 1);
                return llmOutputColumns(upCols, node);
            }
            default:
                return new ArrayList<>();
        }
    }

    /** 大模型节点输出 = 上游逻辑列 + 新字段（STRING）；未配置时容忍，运行/预览期再校验。 */
    private List<OutputColumn> llmOutputColumns(List<OutputColumn> upCols, DagNode node) {
        List<OutputColumn> result = new ArrayList<>();
        for (OutputColumn column : upCols) {
            result.add(new OutputColumn(column.getName(), column.getDorisType(),
                    column.getComment()));
        }
        String output = node.config().path("outputField").asText("").trim();
        if (!output.isEmpty() && findColumn(result, output) == null) {
            result.add(new OutputColumn(output, "STRING",
                    resolveComment(node.text("outputComment", null), null, output)));
        }
        return result;
    }

    /** 指定节点的逻辑输出列（草稿 DAG，不要求已保存）。 */
    public List<OutputColumn> nodeColumns(JsonNode dagJson, long flowId, String nodeId) {
        Dag dag = Dag.parse(dagJson);
        DagNode node = dag.node(nodeId);
        if (node == null) {
            return new ArrayList<>();
        }
        return outputColumns(node, dag, flowId, new LinkedHashSet<>(), 0);
    }

    /** 指定节点实际读取的物化表（source 返回源副本表）；无法确定时返回 null。 */
    public String materializedTable(JsonNode dagJson, long flowId, String nodeId) {
        Dag dag = Dag.parse(dagJson);
        DagNode node = dag.node(nodeId);
        if (node == null) {
            return null;
        }
        Set<String> missing = new LinkedHashSet<>();
        String table = tableOf(node, dag, flowId, missing);
        return table == null || table.startsWith("<") ? null : table;
    }

    private List<OutputColumn> sourceColumns(DagNode node) {
        List<OutputColumn> result = new ArrayList<>();
        JsonNode fields = node.array("fields");
        if (fields == null) {
            return result;
        }
        Long dataSourceId = node.longValue("dataSourceId");
        for (JsonNode f : fields) {
            String name = f.path("name").asText("");
            String type = f.path("type").asText("STRING");
            if (!name.isEmpty()) {
                String comment = f.path("comment").asText("");
                result.add(new OutputColumn(name, dorisType(dataSourceId, type),
                        comment.trim().isEmpty() ? name : comment.trim()));
            }
        }
        return result;
    }

    private static String typeOf(List<OutputColumn> columns, String name, String fallback) {
        for (OutputColumn c : columns) {
            if (c.getName().equals(name)) {
                return c.getDorisType();
            }
        }
        return fallback;
    }

    private static String numericOrDouble(String type) {
        String t = type == null ? "" : type.toUpperCase(Locale.ROOT);
        if (t.startsWith("DECIMAL") || t.startsWith("DOUBLE") || t.startsWith("FLOAT")
                || t.startsWith("BIGINT") || t.startsWith("INT") || t.startsWith("SMALLINT")
                || t.startsWith("TINYINT") || t.startsWith("LARGEINT")) {
            return type;
        }
        return "DOUBLE";
    }

    // ------------------------------------------------------------ convert

    private static final Set<String> CONVERT_TYPES = new LinkedHashSet<>(java.util.Arrays.asList(
            "STRING", "INT", "BIGINT", "DOUBLE", "DECIMAL", "DATE", "DATETIME", "BOOLEAN"));

    private static final class ConvertRow {
        final String field;
        final String targetType;
        final Integer length;
        final Integer precision;
        final String format;
        final String trim;
        final boolean emptyToNull;
        final String output;
        final boolean remove;
        final String comment;

        ConvertRow(String field, String targetType, Integer length, Integer precision, String format,
                   String trim, boolean emptyToNull, String output, boolean remove,
                   String comment) {
            this.field = field;
            this.targetType = targetType;
            this.length = length;
            this.precision = precision;
            this.format = format;
            this.trim = trim;
            this.emptyToNull = emptyToNull;
            this.output = output;
            this.remove = remove;
            this.comment = comment;
        }
    }

    private List<ConvertRow> parseConversions(DagNode node) {
        List<ConvertRow> rows = new ArrayList<>();
        JsonNode conversions = node.array("conversions");
        if (conversions == null) {
            return rows;
        }
        for (JsonNode c : conversions) {
            String field = c.path("field").asText("").trim();
            if (field.isEmpty()) {
                continue;
            }
            String targetType = c.path("targetType").asText("").trim().toUpperCase(Locale.ROOT);
            String format = c.path("format").asText("").trim();
            rows.add(new ConvertRow(
                    field,
                    targetType,
                    intOrNull(c.get("length")),
                    intOrNull(c.get("precision")),
                    format.isEmpty() ? null : format,
                    c.path("trim").asText("NONE").trim().toUpperCase(Locale.ROOT),
                    c.path("emptyToNull").asBoolean(false),
                    c.path("output").asText("").trim(),
                    c.path("remove").asBoolean(false),
                    c.path("comment").asText(null)));
        }
        return rows;
    }

    private static Integer intOrNull(JsonNode value) {
        if (value == null || value.isNull()) {
            return null;
        }
        if (value.isNumber()) {
            return value.asInt();
        }
        try {
            return Integer.valueOf(value.asText().trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** 按 field 匹配转换行：先精确、后忽略大小写。 */
    private static ConvertRow matchConversion(List<ConvertRow> rows, String column) {
        for (ConvertRow row : rows) {
            if (row.field.equals(column)) {
                return row;
            }
        }
        for (ConvertRow row : rows) {
            if (row.field.equalsIgnoreCase(column)) {
                return row;
            }
        }
        return null;
    }

    private static OutputColumn findColumn(List<OutputColumn> columns, String name) {
        for (OutputColumn c : columns) {
            if (c.getName().equals(name)) {
                return c;
            }
        }
        for (OutputColumn c : columns) {
            if (c.getName().equalsIgnoreCase(name)) {
                return c;
            }
        }
        return null;
    }

    private static String outputName(ConvertRow row, String upstreamName) {
        return row == null || row.output.isEmpty() ? upstreamName : row.output;
    }

    private static void validateConversions(DagNode node, List<ConvertRow> rows,
                                            List<OutputColumn> upCols) {
        if (upCols.isEmpty()) {
            throw convertError(node, "CONVERT_UPSTREAM_UNKNOWN",
                    "类型转换无法确定上游字段，请先配置上游节点并获取字段");
        }
        for (ConvertRow row : rows) {
            if (findColumn(upCols, row.field) == null) {
                throw convertError(node, "CONVERT_FIELD_UNKNOWN",
                        "类型转换引用了不存在的字段：" + row.field);
            }
            if (row.remove || row.targetType.isEmpty()) {
                continue;
            }
            if (!CONVERT_TYPES.contains(row.targetType)) {
                throw convertError(node, "CONVERT_TYPE_UNSUPPORTED",
                        "不支持的目标类型：" + row.targetType);
            }
            if ("DECIMAL".equals(row.targetType)) {
                int p = decimalPrecision(row);
                int s = decimalScale(row);
                if (p < 1 || p > 38 || s < 0 || s > p) {
                    throw convertError(node, "CONVERT_TYPE_UNSUPPORTED",
                            "不支持的目标类型：DECIMAL(" + p + "," + s + ")");
                }
            }
        }
        Set<String> outputs = new LinkedHashSet<>();
        for (OutputColumn column : upCols) {
            ConvertRow row = matchConversion(rows, column.getName());
            if (row != null && row.remove) {
                continue;
            }
            String out = outputName(row, column.getName());
            if (!outputs.add(out.toLowerCase(Locale.ROOT))) {
                throw convertError(node, "CONVERT_DUPLICATE_OUTPUT",
                        "类型转换输出字段重名：" + out);
            }
        }
    }

    private static BizException convertError(DagNode node, String reason, String message) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("nodeId", node.id());
        data.put("reason", reason);
        return new BizException(ErrorCode.DAG_INVALID, message, data);
    }

    private static int decimalPrecision(ConvertRow row) {
        return row.length == null || row.length <= 0 ? 18 : row.length;
    }

    private static int decimalScale(ConvertRow row) {
        return row.precision == null || row.precision < 0 ? 0 : row.precision;
    }

    private static String decimalType(ConvertRow row) {
        return "DECIMAL(" + decimalPrecision(row) + "," + decimalScale(row) + ")";
    }

    private static String convertExpression(String base, ConvertRow row) {
        if (row.targetType.isEmpty()) {
            return base;
        }
        String x = base;
        switch (row.trim) {
            case "LEFT":
                x = "LTRIM(" + x + ")";
                break;
            case "RIGHT":
                x = "RTRIM(" + x + ")";
                break;
            case "BOTH":
                x = "TRIM(" + x + ")";
                break;
            default:
                break;
        }
        if (row.emptyToNull) {
            x = "NULLIF(" + x + ",'')";
        }
        switch (row.targetType) {
            case "STRING":
                return "CAST(" + x + " AS STRING)";
            case "INT":
                return "CAST(" + x + " AS INT)";
            case "BIGINT":
                return "CAST(" + x + " AS BIGINT)";
            case "DOUBLE":
                return "CAST(" + x + " AS DOUBLE)";
            case "DECIMAL":
                return "CAST(" + x + " AS " + decimalType(row) + ")";
            case "DATE":
                return row.format == null
                        ? "CAST(" + x + " AS DATE)"
                        : "CAST(STR_TO_DATE(" + x + "," + stringLiteral(row.format) + ") AS DATE)";
            case "DATETIME":
                return row.format == null
                        ? "CAST(" + x + " AS DATETIME)"
                        : "STR_TO_DATE(" + x + "," + stringLiteral(row.format) + ")";
            case "BOOLEAN":
                return "CAST(" + x + " AS BOOLEAN)";
            default:
                return base;
        }
    }

    private static String convertOutputType(ConvertRow row) {
        switch (row.targetType) {
            case "STRING":
                return "VARCHAR(" + (row.length == null || row.length <= 0 ? 255 : row.length) + ")";
            case "INT":
                return "INT";
            case "BIGINT":
                return "BIGINT";
            case "DOUBLE":
                return "DOUBLE";
            case "DECIMAL":
                return decimalType(row);
            case "DATE":
                return "DATE";
            case "DATETIME":
                return "DATETIME";
            case "BOOLEAN":
                return "BOOLEAN";
            default:
                return "STRING";
        }
    }

    private static String stringLiteral(String value) {
        return "'" + value.replace("'", "''") + "'";
    }

    /** 用户自由文本（替换/查找内容）额外转义反斜杠，避免 Doris 把 \\d 当作转义序列。 */
    private static String escapedStringLiteral(String value) {
        String escaped = value == null ? "" : value.replace("\\", "\\\\").replace("'", "''");
        return "'" + escaped + "'";
    }

    // ------------------------------------------------------ calculator

    private enum CalcCategory {
        NUMERIC, DATE_SHIFT, DATE_DIFF, DATE_EXTRACT, DATE_FORMAT, DATE_PARSE,
        STRING, LENGTH, GENERIC
    }

    private static final String ARG_FIELD = "FIELD";
    private static final String ARG_LITERAL = "LITERAL";

    private static final class CalcSpec {
        final CalcCategory category;
        final int arity;
        final boolean bOptional;
        final String bDefaultMode;
        final String cDefaultMode;
        final boolean bLiteralOnly;

        CalcSpec(CalcCategory category, int arity, boolean bOptional, String bDefaultMode,
                 String cDefaultMode, boolean bLiteralOnly) {
            this.category = category;
            this.arity = arity;
            this.bOptional = bOptional;
            this.bDefaultMode = bDefaultMode;
            this.cDefaultMode = cDefaultMode;
            this.bLiteralOnly = bLiteralOnly;
        }
    }

    /** 运算 → 类别/参数个数/常量规则。MAX 仅 64 个键，使用 LinkedHashMap 保持错误提示稳定。 */
    private static final Map<String, CalcSpec> CALC_SPECS = new LinkedHashMap<>();

    static {
        numeric2("ADD");
        numeric2("SUBTRACT");
        numeric2("MULTIPLY");
        numeric2("DIVIDE");
        numeric2("MOD");
        numeric3("ADD3", ARG_FIELD, ARG_FIELD);
        numeric3("MULTIPLY3", ARG_FIELD, ARG_FIELD);
        numeric3("AVG3", ARG_FIELD, ARG_FIELD);
        numeric2("MIN");
        numeric2("MAX");
        addSpec("ROUND", CalcCategory.NUMERIC, 2, true, ARG_FIELD, ARG_FIELD, false);
        addSpec("STDROUND", CalcCategory.NUMERIC, 2, true, ARG_FIELD, ARG_FIELD, false);
        addSpec("CEIL", CalcCategory.NUMERIC, 1, false, ARG_FIELD, ARG_FIELD, false);
        addSpec("FLOOR", CalcCategory.NUMERIC, 1, false, ARG_FIELD, ARG_FIELD, false);
        addSpec("NVL", CalcCategory.GENERIC, 2, false, ARG_FIELD, ARG_FIELD, false);

        for (String unit : new String[]{"DAYS", "MONTHS", "HOURS", "MINUTES", "SECONDS"}) {
            addSpec("DATE_ADD_" + unit, CalcCategory.DATE_SHIFT, 2, false,
                    ARG_LITERAL, ARG_LITERAL, false);
            addSpec("DATE_SUB_" + unit, CalcCategory.DATE_SHIFT, 2, false,
                    ARG_LITERAL, ARG_LITERAL, false);
        }
        addSpec("DATE_DIFF_DAYS", CalcCategory.DATE_DIFF, 2, false,
                ARG_FIELD, ARG_FIELD, false);
        addSpec("DATE_DIFF_HOURS", CalcCategory.DATE_DIFF, 2, false,
                ARG_FIELD, ARG_FIELD, false);
        addSpec("DATE_DIFF_MINUTES", CalcCategory.DATE_DIFF, 2, false,
                ARG_FIELD, ARG_FIELD, false);
        addSpec("DATE_DIFF_SECONDS", CalcCategory.DATE_DIFF, 2, false,
                ARG_FIELD, ARG_FIELD, false);

        for (String op : new String[]{"YEAR_OF_DATE", "MONTH_OF_DATE", "DAY_OF_MONTH",
                "DAY_OF_WEEK", "DAY_OF_YEAR", "WEEK_OF_YEAR", "QUARTER_OF_DATE",
                "HOUR_OF_DAY", "MINUTE_OF_HOUR", "SECOND_OF_MINUTE"}) {
            addSpec(op, CalcCategory.DATE_EXTRACT, 1, false, ARG_FIELD, ARG_FIELD, false);
        }

        addSpec("DATE_FORMAT", CalcCategory.DATE_FORMAT, 2, false,
                ARG_LITERAL, ARG_LITERAL, true);
        addSpec("DATE_PARSE", CalcCategory.DATE_PARSE, 2, false,
                ARG_LITERAL, ARG_LITERAL, true);

        for (String op : new String[]{"UPPER", "LOWER", "INITCAP", "TRIM", "LTRIM", "RTRIM"}) {
            addSpec(op, CalcCategory.STRING, 1, false, ARG_FIELD, ARG_FIELD, false);
        }
        addSpec("LENGTH", CalcCategory.LENGTH, 1, false, ARG_FIELD, ARG_FIELD, false);
        addSpec("SUBSTRING", CalcCategory.STRING, 3, false,
                ARG_LITERAL, ARG_LITERAL, false);
        addSpec("LEFT", CalcCategory.STRING, 2, false, ARG_FIELD, ARG_FIELD, false);
        addSpec("RIGHT", CalcCategory.STRING, 2, false, ARG_FIELD, ARG_FIELD, false);
        addSpec("REPLACE", CalcCategory.STRING, 3, false,
                ARG_LITERAL, ARG_LITERAL, false);
        addSpec("CONCAT2", CalcCategory.STRING, 2, false, ARG_FIELD, ARG_FIELD, false);
        addSpec("CONCAT3", CalcCategory.STRING, 3, false, ARG_FIELD, ARG_FIELD, false);
        addSpec("LPAD", CalcCategory.STRING, 3, false,
                ARG_LITERAL, ARG_LITERAL, false);
        addSpec("RPAD", CalcCategory.STRING, 3, false,
                ARG_LITERAL, ARG_LITERAL, false);
    }

    private static void numeric2(String op) {
        addSpec(op, CalcCategory.NUMERIC, 2, false, ARG_FIELD, ARG_FIELD, false);
    }

    private static void numeric3(String op, String bMode, String cMode) {
        addSpec(op, CalcCategory.NUMERIC, 3, false, bMode, cMode, false);
    }

    private static void addSpec(String op, CalcCategory category, int arity, boolean bOptional,
                                String bMode, String cMode, boolean bLiteralOnly) {
        CALC_SPECS.put(op, new CalcSpec(category, arity, bOptional, bMode, cMode, bLiteralOnly));
    }

    private static final Set<String> CALC_TYPES = new LinkedHashSet<>(java.util.Arrays.asList(
            "DOUBLE", "DECIMAL", "BIGINT", "INT", "DATE", "DATETIME", "STRING"));

    private static final class CalculatorRow {
        String output;
        final String operation;
        final String fieldA;
        final String fieldB;
        final String fieldC;
        final String argBType;
        final String argCType;
        final String literalB;
        final String literalC;
        final String returnType;
        final Integer length;
        final Integer precision;
        final String comment;

        CalculatorRow(String output, String operation, String fieldA, String fieldB, String fieldC,
                      String argBType, String argCType, String literalB, String literalC,
                      String returnType, Integer length, Integer precision, String comment) {
            this.output = output;
            this.operation = operation;
            this.fieldA = fieldA;
            this.fieldB = fieldB;
            this.fieldC = fieldC;
            this.argBType = argBType;
            this.argCType = argCType;
            this.literalB = literalB;
            this.literalC = literalC;
            this.returnType = returnType;
            this.length = length;
            this.precision = precision;
            this.comment = comment;
        }
    }

    private List<CalculatorRow> parseCalculations(DagNode node) {
        List<CalculatorRow> rows = new ArrayList<>();
        JsonNode calculations = node.array("calculations");
        if (calculations == null) {
            return rows;
        }
        for (JsonNode c : calculations) {
            String operation = c.path("operation").asText("").trim().toUpperCase(Locale.ROOT);
            CalcSpec spec = CALC_SPECS.get(operation);
            String bDefault = spec == null ? ARG_FIELD : spec.bDefaultMode;
            String cDefault = spec == null ? ARG_FIELD : spec.cDefaultMode;
            String returnType = c.path("returnType").asText("").trim().toUpperCase(Locale.ROOT);
            rows.add(new CalculatorRow(
                    c.path("output").asText("").trim(),
                    operation,
                    c.path("fieldA").asText("").trim(),
                    c.path("fieldB").asText("").trim(),
                    c.path("fieldC").asText("").trim(),
                    argumentMode(c.path("argBType").asText(""), bDefault),
                    argumentMode(c.path("argCType").asText(""), cDefault),
                    textOrNull(c.get("literalB")),
                    textOrNull(c.get("literalC")),
                    returnType,
                    intOrNull(c.get("length")),
                    intOrNull(c.get("precision")),
                    c.path("comment").asText(null)));
        }
        return rows;
    }

    private static String argumentMode(String raw, String fallback) {
        if (raw == null || raw.trim().isEmpty()) {
            return fallback;
        }
        return raw.trim().toUpperCase(Locale.ROOT);
    }

    private static String textOrNull(JsonNode value) {
        if (value == null || value.isNull()) {
            return null;
        }
        return value.asText();
    }

    private static void validateCalculations(DagNode node, List<CalculatorRow> rows,
                                             List<OutputColumn> upCols) {
        assignCalculatorOutputNames(node, rows, upCols);
        for (CalculatorRow row : rows) {
            CalcSpec spec = CALC_SPECS.get(row.operation);
            if (spec == null) {
                throw nodeError(node, "CALC_OPERATION_INVALID",
                        row.operation.isEmpty()
                                ? "Calculator 运算不能为空"
                                : "Calculator 不支持的运算：" + row.operation);
            }
            requireCalculatorField(node, row, "A", row.fieldA, upCols);
            if (spec.arity >= 2) {
                validateCalculatorArgument(node, row, "B", row.argBType, row.fieldB,
                        row.literalB, spec.bLiteralOnly, spec.bOptional, upCols);
            }
            if (spec.arity >= 3) {
                validateCalculatorArgument(node, row, "C", row.argCType, row.fieldC,
                        row.literalC, false, false, upCols);
            }
            calculatorType(node, row, spec);
        }
    }

    /**
     * Calculator 输出列名：用户填写的先占位并校验重名；留空的按 1 基序号生成
     * calc_&lt;index&gt;，与上游或已占用名冲突时追加 _2/_3…，结果稳定可复现。
     */
    private static void assignCalculatorOutputNames(DagNode node, List<CalculatorRow> rows,
                                                    List<OutputColumn> upCols) {
        Set<String> used = new LinkedHashSet<>();
        for (OutputColumn column : upCols) {
            used.add(column.getName().toLowerCase(Locale.ROOT));
        }
        for (CalculatorRow row : rows) {
            if (row.output.isEmpty()) {
                continue;
            }
            String out;
            try {
                out = Identifiers.requireField(row.output);
            } catch (BizException e) {
                throw nodeError(node, "CALC_OUTPUT_INVALID",
                        "Calculator 输出字段名不合法：" + row.output);
            }
            if (!used.add(out.toLowerCase(Locale.ROOT))) {
                throw nodeError(node, "CALC_OUTPUT_DUPLICATE",
                        "Calculator 输出字段重名：" + out);
            }
            row.output = out;
        }
        for (int i = 0; i < rows.size(); i++) {
            CalculatorRow row = rows.get(i);
            if (!row.output.isEmpty()) {
                continue;
            }
            row.output = uniqueColumnName("calc_" + (i + 1), used);
        }
    }

    private static void validateCalculatorArgument(DagNode node, CalculatorRow row, String label,
                                                   String mode, String field, String literal,
                                                   boolean literalOnly, boolean optional,
                                                   List<OutputColumn> upCols) {
        boolean absent = field.isEmpty() && literal == null;
        if (optional && absent) {
            return;
        }
        if (!ARG_FIELD.equals(mode) && !ARG_LITERAL.equals(mode)) {
            throw calcArgumentError(node, row,
                    "Calculator 运算 " + row.operation + " 参数 " + label + " 的取值方式不支持：" + mode);
        }
        if (ARG_LITERAL.equals(mode)) {
            if (literal == null) {
                throw calcArgumentError(node, row,
                        "Calculator 运算 " + row.operation + " 参数 " + label + " 的常量不能为空");
            }
            if (literalOnly && literal.trim().isEmpty()) {
                throw calcArgumentError(node, row,
                        "Calculator 运算 " + row.operation + " 参数 " + label + " 需要非空的格式掩码");
            }
            return;
        }
        if (literalOnly) {
            throw calcArgumentError(node, row,
                    "Calculator 运算 " + row.operation + " 参数 " + label + " 仅支持常量模式");
        }
        requireCalculatorField(node, row, label, field, upCols);
    }

    private static BizException calcArgumentError(DagNode node, CalculatorRow row, String message) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("nodeId", node.id());
        data.put("reason", "CALC_ARGUMENT_INVALID");
        data.put("operation", row.operation);
        data.put("output", row.output);
        return new BizException(ErrorCode.DAG_INVALID, message, data);
    }

    private static void requireCalculatorField(DagNode node, CalculatorRow row, String label,
                                               String field, List<OutputColumn> upCols) {
        if (field.isEmpty()) {
            throw nodeError(node, "CALC_FIELD_MISSING",
                    "Calculator 运算 " + row.operation + " 缺少输入字段 " + label);
        }
        if (findColumn(upCols, field) == null) {
            throw nodeError(node, "CALC_FIELD_UNKNOWN",
                    "Calculator 引用了不存在的字段：" + field);
        }
    }

    private static Set<String> calculatorAllowedTypes(CalcCategory category) {
        switch (category) {
            case NUMERIC:
                return new LinkedHashSet<>(java.util.Arrays.asList(
                        "DOUBLE", "DECIMAL", "BIGINT", "INT"));
            case DATE_SHIFT:
                return new LinkedHashSet<>(java.util.Arrays.asList("DATE", "DATETIME"));
            case DATE_DIFF:
                return new LinkedHashSet<>(java.util.Arrays.asList("BIGINT", "INT"));
            case DATE_EXTRACT:
                return new LinkedHashSet<>(java.util.Arrays.asList("INT", "BIGINT"));
            case DATE_FORMAT:
            case STRING:
                return new LinkedHashSet<>(java.util.Collections.singletonList("STRING"));
            case DATE_PARSE:
                return new LinkedHashSet<>(java.util.Arrays.asList("DATETIME", "DATE"));
            case LENGTH:
                return new LinkedHashSet<>(java.util.Arrays.asList("INT", "BIGINT"));
            case GENERIC:
            default:
                return new LinkedHashSet<>(java.util.Arrays.asList(
                        "DOUBLE", "DECIMAL", "BIGINT", "INT", "STRING", "DATE", "DATETIME"));
        }
    }

    private static String calculatorDefaultType(CalcCategory category) {
        switch (category) {
            case DATE_SHIFT:
                return "DATETIME";
            case DATE_DIFF:
                return "BIGINT";
            case DATE_EXTRACT:
                return "INT";
            case DATE_FORMAT:
            case STRING:
                return "STRING";
            case DATE_PARSE:
                return "DATETIME";
            case LENGTH:
                return "BIGINT";
            case NUMERIC:
            case GENERIC:
            default:
                return "DOUBLE";
        }
    }

    private static String calculatorType(DagNode node, CalculatorRow row, CalcSpec spec) {
        String effective = row.returnType.isEmpty()
                ? calculatorDefaultType(spec.category) : row.returnType;
        if (!CALC_TYPES.contains(effective)
                || !calculatorAllowedTypes(spec.category).contains(effective)) {
            throw nodeError(node, "CALC_OUTPUT_INVALID",
                    "Calculator 运算 " + row.operation + " 不支持的目标类型：" + effective);
        }
        if ("DECIMAL".equals(effective)) {
            int p = row.length == null || row.length <= 0 ? 18 : row.length;
            int s = row.precision == null || row.precision < 0 ? 2 : row.precision;
            if (p < 1 || p > 38 || s < 0 || s > p) {
                throw nodeError(node, "CALC_OUTPUT_INVALID",
                        "Calculator 目标类型 DECIMAL(" + p + "," + s + ") 不合法");
            }
            return "DECIMAL(" + p + "," + s + ")";
        }
        if ("STRING".equals(effective)) {
            int len = row.length == null || row.length <= 0 ? 255 : row.length;
            return "VARCHAR(" + len + ")";
        }
        return effective;
    }

    private static String calculatorCastType(DagNode node, CalculatorRow row, CalcSpec spec) {
        String type = calculatorType(node, row, spec);
        return type.startsWith("VARCHAR") ? "STRING" : type;
    }

    private static String calculatorFieldOperand(String alias, List<OutputColumn> cols, String field,
                                                 Identifiers.QuoteStyle q) {
        if (field.isEmpty()) {
            return null;
        }
        OutputColumn column = findColumn(cols, field);
        return column == null ? null : Identifiers.ref(alias, column.getName(), q);
    }

    private static String calculatorArgumentOperand(String alias, List<OutputColumn> cols,
                                                    String mode, String field, String literal,
                                                    Identifiers.QuoteStyle q) {
        if (ARG_LITERAL.equals(mode)) {
            return literal == null ? null : stringLiteral(literal);
        }
        if (field.isEmpty()) {
            return null;
        }
        OutputColumn column = findColumn(cols, field);
        return column == null ? null : Identifiers.ref(alias, column.getName(), q);
    }

    private static String calculatorExpression(CalculatorRow row, String a, String b, String c) {
        switch (row.operation) {
            case "ADD":
                return a + " + " + b;
            case "SUBTRACT":
                return a + " - " + b;
            case "MULTIPLY":
                return a + " * " + b;
            case "DIVIDE":
                return a + " / " + b;
            case "MOD":
                return a + " % " + b;
            case "ADD3":
                return a + " + " + b + " + " + c;
            case "MULTIPLY3":
                return a + " * " + b + " * " + c;
            case "AVG3":
                return "(" + a + " + " + b + " + " + c + ") / 3";
            case "MIN":
                return "LEAST(" + a + ", " + b + ")";
            case "MAX":
                return "GREATEST(" + a + ", " + b + ")";
            // ROUND_BANKERS：半偶舍入（2.5→2、3.5→4、-2.5→-2），Doris 4.x 原生函数。
            case "ROUND":
                return b == null ? "ROUND_BANKERS(" + a + ")" : "ROUND_BANKERS(" + a + ", " + b + ")";
            // ROUND：半远离零（2.5→3、-2.5→-3），与 MySQL/Doris 一致。
            case "STDROUND":
                return b == null ? "ROUND(" + a + ")" : "ROUND(" + a + ", " + b + ")";
            case "CEIL":
                return "CEIL(" + a + ")";
            case "FLOOR":
                return "FLOOR(" + a + ")";
            case "NVL":
                return "IFNULL(" + a + ", " + b + ")";
            case "DATE_ADD_DAYS":
                return "DATE_ADD(" + a + ", INTERVAL " + b + " DAY)";
            case "DATE_ADD_MONTHS":
                return "DATE_ADD(" + a + ", INTERVAL " + b + " MONTH)";
            case "DATE_ADD_HOURS":
                return "DATE_ADD(" + a + ", INTERVAL " + b + " HOUR)";
            case "DATE_ADD_MINUTES":
                return "DATE_ADD(" + a + ", INTERVAL " + b + " MINUTE)";
            case "DATE_ADD_SECONDS":
                return "DATE_ADD(" + a + ", INTERVAL " + b + " SECOND)";
            case "DATE_SUB_DAYS":
                return "DATE_SUB(" + a + ", INTERVAL " + b + " DAY)";
            case "DATE_SUB_MONTHS":
                return "DATE_SUB(" + a + ", INTERVAL " + b + " MONTH)";
            case "DATE_SUB_HOURS":
                return "DATE_SUB(" + a + ", INTERVAL " + b + " HOUR)";
            case "DATE_SUB_MINUTES":
                return "DATE_SUB(" + a + ", INTERVAL " + b + " MINUTE)";
            case "DATE_SUB_SECONDS":
                return "DATE_SUB(" + a + ", INTERVAL " + b + " SECOND)";
            case "DATE_DIFF_DAYS":
                return "DATEDIFF(" + a + ", " + b + ")";
            case "DATE_DIFF_HOURS":
                return "TIMESTAMPDIFF(HOUR, " + b + ", " + a + ")";
            case "DATE_DIFF_MINUTES":
                return "TIMESTAMPDIFF(MINUTE, " + b + ", " + a + ")";
            case "DATE_DIFF_SECONDS":
                return "TIMESTAMPDIFF(SECOND, " + b + ", " + a + ")";
            case "YEAR_OF_DATE":
                return "YEAR(" + a + ")";
            case "MONTH_OF_DATE":
                return "MONTH(" + a + ")";
            case "DAY_OF_MONTH":
                return "DAY(" + a + ")";
            case "DAY_OF_WEEK":
                return "DAYOFWEEK(" + a + ")";
            case "DAY_OF_YEAR":
                return "DAYOFYEAR(" + a + ")";
            case "WEEK_OF_YEAR":
                // WEEKOFYEAR：ISO 周（周一为周首、含 4 天以上为第 1 周，范围 1-53）。
                return "WEEKOFYEAR(" + a + ")";
            case "QUARTER_OF_DATE":
                return "QUARTER(" + a + ")";
            case "HOUR_OF_DAY":
                return "HOUR(" + a + ")";
            case "MINUTE_OF_HOUR":
                return "MINUTE(" + a + ")";
            case "SECOND_OF_MINUTE":
                return "SECOND(" + a + ")";
            case "DATE_FORMAT":
                return "DATE_FORMAT(" + a + ", " + b + ")";
            case "DATE_PARSE":
                return "STR_TO_DATE(" + a + ", " + b + ")";
            case "UPPER":
                return "UPPER(" + a + ")";
            case "LOWER":
                return "LOWER(" + a + ")";
            case "INITCAP":
                return "INITCAP(" + a + ")";
            case "TRIM":
                return "TRIM(" + a + ")";
            case "LTRIM":
                return "LTRIM(" + a + ")";
            case "RTRIM":
                return "RTRIM(" + a + ")";
            case "LENGTH":
                return "LENGTH(" + a + ")";
            case "SUBSTRING":
                return "SUBSTRING(" + a + ", " + b + ", " + c + ")";
            case "LEFT":
                return "LEFT(" + a + ", " + b + ")";
            case "RIGHT":
                return "RIGHT(" + a + ", " + b + ")";
            case "REPLACE":
                return "REPLACE(" + a + ", " + b + ", " + c + ")";
            case "CONCAT2":
                return "CONCAT(" + a + ", " + b + ")";
            case "CONCAT3":
                return "CONCAT(" + a + ", " + b + ", " + c + ")";
            case "LPAD":
                return "LPAD(" + a + ", " + b + ", " + c + ")";
            case "RPAD":
                return "RPAD(" + a + ", " + b + ", " + c + ")";
            default:
                return a;
        }
    }

    // --------------------------------------------------------- formula

    private static final int MAX_FORMULA_LENGTH = 2000;

    private static final class FormulaRow {
        final String output;
        final String expression;
        final String returnType;
        final Integer length;
        final Integer precision;
        final String comment;

        FormulaRow(String output, String expression, String returnType,
                   Integer length, Integer precision, String comment) {
            this.output = output;
            this.expression = expression;
            this.returnType = returnType;
            this.length = length;
            this.precision = precision;
            this.comment = comment;
        }
    }

    private List<FormulaRow> parseFormulas(DagNode node) {
        List<FormulaRow> rows = new ArrayList<>();
        JsonNode formulas = node.array("formulas");
        if (formulas == null) {
            return rows;
        }
        for (JsonNode f : formulas) {
            String returnType = f.path("returnType").asText("").trim().toUpperCase(Locale.ROOT);
            rows.add(new FormulaRow(
                    f.path("output").asText("").trim(),
                    f.path("expression").asText("").trim(),
                    returnType.isEmpty() ? "DOUBLE" : returnType,
                    intOrNull(f.get("length")),
                    intOrNull(f.get("precision")),
                    f.path("comment").asText(null)));
        }
        return rows;
    }

    private List<String> compileFormulas(DagNode node, List<FormulaRow> rows,
                                         List<OutputColumn> upCols, String alias,
                                         Identifiers.QuoteStyle q) {
        Set<String> outputs = new LinkedHashSet<>();
        for (OutputColumn column : upCols) {
            outputs.add(column.getName().toLowerCase(Locale.ROOT));
        }
        List<String> expressions = new ArrayList<>();
        for (FormulaRow row : rows) {
            String out;
            try {
                out = Identifiers.requireField(row.output);
            } catch (BizException e) {
                throw nodeError(node, "FORMULA_OUTPUT_INVALID",
                        row.output.isEmpty()
                                ? "Formula 输出字段不能为空"
                                : "Formula 输出字段名不合法：" + row.output);
            }
            if (!outputs.add(out.toLowerCase(Locale.ROOT))) {
                throw nodeError(node, "FORMULA_OUTPUT_DUPLICATE",
                        "Formula 输出字段重名：" + out);
            }
            if (row.expression.isEmpty()) {
                throw nodeError(node, "FORMULA_EXPRESSION_EMPTY",
                        "Formula 表达式不能为空：" + out);
            }
            if (row.expression.length() > MAX_FORMULA_LENGTH) {
                throw nodeError(node, "FORMULA_SYNTAX",
                        "Formula 表达式不能超过 " + MAX_FORMULA_LENGTH + " 字符");
            }
            formulaType(node, row);
            expressions.add(new FormulaParser(node, upCols, alias, q, row.expression).parse());
        }
        return expressions;
    }

    private static String formulaType(DagNode node, FormulaRow row) {
        switch (row.returnType) {
            case "STRING":
                return "VARCHAR(" + formulaStringLength(row) + ")";
            case "DECIMAL":
                return formulaDecimalType(node, row);
            case "DOUBLE":
            case "BIGINT":
            case "INT":
                return row.returnType;
            default:
                throw nodeError(node, "FORMULA_OUTPUT_INVALID",
                        "Formula 不支持的目标类型：" + row.returnType);
        }
    }

    private static String formulaCastType(DagNode node, FormulaRow row) {
        if ("STRING".equals(row.returnType)) {
            return "STRING";
        }
        return formulaType(node, row);
    }

    private static int formulaStringLength(FormulaRow row) {
        return row.length == null || row.length <= 0 ? 255 : row.length;
    }

    private static String formulaDecimalType(DagNode node, FormulaRow row) {
        int p = row.length == null || row.length <= 0 ? 18 : row.length;
        int s = row.precision == null || row.precision < 0 ? 2 : row.precision;
        if (p < 1 || p > 38 || s < 0 || s > p) {
            throw nodeError(node, "FORMULA_OUTPUT_INVALID",
                    "Formula 目标类型 DECIMAL(" + p + "," + s + ") 不合法");
        }
        return "DECIMAL(" + p + "," + s + ")";
    }

    private static BizException nodeError(DagNode node, String reason, String message) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("nodeId", node.id());
        data.put("reason", reason);
        return new BizException(ErrorCode.DAG_INVALID, message, data);
    }

    private static final class FormulaToken {
        enum Type {
            NUMBER, STRING, FIELD, IDENT, OP, LPAREN, RPAREN, COMMA, END
        }

        final Type type;
        final String text;

        FormulaToken(Type type, String text) {
            this.type = type;
            this.text = text;
        }
    }

    private static final class FormulaExpr {
        final int precedence;
        final String sql;

        FormulaExpr(int precedence, String sql) {
            this.precedence = precedence;
            this.sql = sql;
        }
    }

    /**
     * Formula 表达式解析：只接受数字、单引号字符串、[字段]、白名单函数、+ - * / % 与括号，
     * 解析结果直接由 AST 生成 SQL，用户原文不参与拼接。
     */
    private static final class FormulaParser {

        private static final Set<String> SQL_KEYWORDS = new LinkedHashSet<>(java.util.Arrays.asList(
                "SELECT", "FROM", "WHERE", "GROUP", "ORDER", "UNION", "JOIN", "INSERT", "UPDATE",
                "DELETE", "DROP", "CREATE", "ALTER", "INTO", "VALUES", "HAVING", "LIMIT", "WITH",
                "AND", "OR", "NOT"));

        private static final Set<String> FUNCTIONS = new LinkedHashSet<>(java.util.Arrays.asList(
                "SUM", "ABS", "ROUND", "CEIL", "CEILING", "FLOOR", "COALESCE", "IFNULL", "NULLIF",
                "CONCAT", "TRIM", "LTRIM", "RTRIM", "LOWER", "UPPER", "LENGTH", "SUBSTR",
                "SUBSTRING", "GREATEST", "LEAST",
                "NVL", "DATE_FORMAT", "STR_TO_DATE", "DATEDIFF",
                "YEAR", "MONTH", "DAY", "DAYOFWEEK", "DAYOFYEAR", "WEEK", "QUARTER",
                "HOUR", "MINUTE", "SECOND",
                "LEFT", "RIGHT", "REPLACE", "LPAD", "RPAD", "INITCAP"));

        private final DagNode node;
        private final List<OutputColumn> upCols;
        private final String alias;
        private final Identifiers.QuoteStyle q;
        private final List<FormulaToken> tokens = new ArrayList<>();
        private int pos;

        FormulaParser(DagNode node, List<OutputColumn> upCols, String alias,
                      Identifiers.QuoteStyle q, String expression) {
            this.node = node;
            this.upCols = upCols;
            this.alias = alias;
            this.q = q;
            tokenize(expression);
            tokens.add(new FormulaToken(FormulaToken.Type.END, ""));
        }

        String parse() {
            FormulaExpr expr = parseExpression();
            if (peek().type != FormulaToken.Type.END) {
                throw syntax("存在无法解析的内容：" + peek().text);
            }
            return expr.sql;
        }

        private void tokenize(String expression) {
            int i = 0;
            while (i < expression.length()) {
                char c = expression.charAt(i);
                if (Character.isWhitespace(c)) {
                    i++;
                    continue;
                }
                if ((c == '-' && i + 1 < expression.length() && expression.charAt(i + 1) == '-')
                        || (c == '/' && i + 1 < expression.length()
                        && expression.charAt(i + 1) == '*')) {
                    throw syntax("不支持注释");
                }
                if (c == '\'') {
                    StringBuilder sb = new StringBuilder();
                    i++;
                    boolean closed = false;
                    while (i < expression.length()) {
                        char s = expression.charAt(i);
                        if (s == '\'') {
                            if (i + 1 < expression.length() && expression.charAt(i + 1) == '\'') {
                                sb.append('\'');
                                i += 2;
                                continue;
                            }
                            closed = true;
                            i++;
                            break;
                        }
                        sb.append(s);
                        i++;
                    }
                    if (!closed) {
                        throw syntax("字符串未闭合");
                    }
                    tokens.add(new FormulaToken(FormulaToken.Type.STRING, sb.toString()));
                    continue;
                }
                if (Character.isDigit(c)) {
                    int start = i;
                    boolean dot = false;
                    while (i < expression.length()) {
                        char d = expression.charAt(i);
                        if (Character.isDigit(d)) {
                            i++;
                            continue;
                        }
                        if (d == '.' && !dot) {
                            dot = true;
                            i++;
                            continue;
                        }
                        break;
                    }
                    tokens.add(new FormulaToken(FormulaToken.Type.NUMBER,
                            expression.substring(start, i)));
                    continue;
                }
                if (c == '[') {
                    int end = expression.indexOf(']', i + 1);
                    if (end < 0) {
                        throw syntax("字段引用缺少 ]");
                    }
                    String name = expression.substring(i + 1, end).trim();
                    if (name.isEmpty()) {
                        throw syntax("字段引用不能为空");
                    }
                    if (name.indexOf('`') >= 0 || name.indexOf(';') >= 0 || hasControlChar(name)) {
                        throw syntax("字段引用不合法：" + name);
                    }
                    tokens.add(new FormulaToken(FormulaToken.Type.FIELD, name));
                    i = end + 1;
                    continue;
                }
                if (isIdentStart(c)) {
                    int start = i;
                    while (i < expression.length() && isIdentPart(expression.charAt(i))) {
                        i++;
                    }
                    tokens.add(new FormulaToken(FormulaToken.Type.IDENT,
                            expression.substring(start, i)));
                    continue;
                }
                switch (c) {
                    case '+':
                    case '-':
                    case '*':
                    case '/':
                    case '%':
                        tokens.add(new FormulaToken(FormulaToken.Type.OP, String.valueOf(c)));
                        i++;
                        continue;
                    case '(':
                        tokens.add(new FormulaToken(FormulaToken.Type.LPAREN, "("));
                        i++;
                        continue;
                    case ')':
                        tokens.add(new FormulaToken(FormulaToken.Type.RPAREN, ")"));
                        i++;
                        continue;
                    case ',':
                        tokens.add(new FormulaToken(FormulaToken.Type.COMMA, ","));
                        i++;
                        continue;
                    default:
                        throw syntax("包含非法字符：" + c);
                }
            }
        }

        private FormulaExpr parseExpression() {
            FormulaExpr left = parseTerm();
            while (peek().type == FormulaToken.Type.OP
                    && ("+".equals(peek().text) || "-".equals(peek().text))) {
                String op = next().text;
                left = binary(left, op, parseTerm(), 1);
            }
            return left;
        }

        private FormulaExpr parseTerm() {
            FormulaExpr left = parseUnary();
            while (peek().type == FormulaToken.Type.OP
                    && ("*".equals(peek().text) || "/".equals(peek().text)
                    || "%".equals(peek().text))) {
                String op = next().text;
                left = binary(left, op, parseUnary(), 2);
            }
            return left;
        }

        private FormulaExpr parseUnary() {
            if (peek().type == FormulaToken.Type.OP
                    && ("+".equals(peek().text) || "-".equals(peek().text))) {
                String op = next().text;
                FormulaExpr operand = parseUnary();
                String sql = operand.precedence < 3 ? "(" + operand.sql + ")" : operand.sql;
                return new FormulaExpr(3, op + sql);
            }
            return parsePrimary();
        }

        private FormulaExpr parsePrimary() {
            FormulaToken token = next();
            switch (token.type) {
                case NUMBER:
                    return new FormulaExpr(4, token.text);
                case STRING:
                    return new FormulaExpr(4, stringLiteral(token.text));
                case FIELD:
                    OutputColumn column = findColumn(upCols, token.text);
                    if (column == null) {
                        throw nodeError(node, "FORMULA_FIELD_UNKNOWN",
                                "Formula 引用了不存在的字段：" + token.text);
                    }
                    return new FormulaExpr(4, Identifiers.ref(alias, column.getName(), q));
                case IDENT:
                    if (peek().type != FormulaToken.Type.LPAREN) {
                        throw syntax("未识别的标识符：" + token.text
                                + "，字段请使用 [字段名] 引用");
                    }
                    return parseFunction(token.text);
                case LPAREN:
                    FormulaExpr inner = parseExpression();
                    expect(FormulaToken.Type.RPAREN, ")");
                    return new FormulaExpr(4, "(" + inner.sql + ")");
                default:
                    throw syntax("表达式不完整");
            }
        }

        private FormulaExpr parseFunction(String raw) {
            String name = raw.toUpperCase(Locale.ROOT);
            if (SQL_KEYWORDS.contains(name)) {
                throw syntax("表达式包含不支持的 SQL 关键字：" + name);
            }
            if (isAggregateFunction(name)) {
                throw nodeError(node, "FORMULA_AGGREGATE_UNSUPPORTED",
                        "不支持聚合函数：" + name + "（Formula 为行级变换，不支持跨行聚合）");
            }
            if (!FUNCTIONS.contains(name)) {
                throw nodeError(node, "FORMULA_FUNCTION_UNSUPPORTED",
                        "不支持的函数：" + name);
            }
            expect(FormulaToken.Type.LPAREN, "(");
            List<FormulaExpr> args = new ArrayList<>();
            if (peek().type != FormulaToken.Type.RPAREN) {
                args.add(parseExpression());
                while (peek().type == FormulaToken.Type.COMMA) {
                    next();
                    args.add(parseExpression());
                }
            }
            expect(FormulaToken.Type.RPAREN, ")");
            validateArity(name, args.size());

            if ("SUM".equals(name)) {
                List<String> parts = new ArrayList<>();
                for (FormulaExpr arg : args) {
                    parts.add(arg.precedence < 2 ? "(" + arg.sql + ")" : arg.sql);
                }
                return new FormulaExpr(4, "(" + String.join(" + ", parts) + ")");
            }
            List<String> parts = new ArrayList<>();
            for (FormulaExpr arg : args) {
                parts.add(arg.sql);
            }
            String sqlName = "NVL".equals(name) ? "IFNULL" : name;
            return new FormulaExpr(4, sqlName + "(" + String.join(", ", parts) + ")");
        }

        private static boolean isAggregateFunction(String name) {
            return "COUNT".equals(name) || "AVG".equals(name) || "MIN".equals(name)
                    || "MAX".equals(name) || "GROUP_CONCAT".equals(name)
                    || name.startsWith("STDDEV") || "VARIANCE".equals(name)
                    || name.startsWith("VAR_") || "APPROX_COUNT_DISTINCT".equals(name)
                    || name.startsWith("PERCENTILE") || "MEDIAN".equals(name);
        }

        private void validateArity(String name, int count) {
            boolean ok;
            switch (name) {
                case "SUM":
                    ok = count >= 2;
                    break;
                case "ABS":
                    ok = count == 1;
                    break;
                case "ROUND":
                case "CEIL":
                case "CEILING":
                case "FLOOR":
                    ok = count == 1 || count == 2;
                    break;
                case "COALESCE":
                case "CONCAT":
                case "GREATEST":
                case "LEAST":
                    ok = count >= 2;
                    break;
                case "IFNULL":
                case "NULLIF":
                    ok = count == 2;
                    break;
                case "TRIM":
                    ok = count == 1 || count == 2;
                    break;
                case "LTRIM":
                case "RTRIM":
                case "LOWER":
                case "UPPER":
                case "LENGTH":
                    ok = count == 1;
                    break;
                case "SUBSTR":
                case "SUBSTRING":
                    ok = count == 2 || count == 3;
                    break;
                case "NVL":
                case "DATE_FORMAT":
                case "STR_TO_DATE":
                case "DATEDIFF":
                case "LEFT":
                case "RIGHT":
                    ok = count == 2;
                    break;
                case "YEAR":
                case "MONTH":
                case "DAY":
                case "DAYOFWEEK":
                case "DAYOFYEAR":
                case "WEEK":
                case "QUARTER":
                case "HOUR":
                case "MINUTE":
                case "SECOND":
                case "INITCAP":
                    ok = count == 1;
                    break;
                case "REPLACE":
                case "LPAD":
                case "RPAD":
                    ok = count == 3;
                    break;
                default:
                    ok = true;
                    break;
            }
            if (!ok) {
                throw syntax("函数 " + name + " 参数个数不正确");
            }
        }

        private static FormulaExpr binary(FormulaExpr left, String op, FormulaExpr right,
                                          int precedence) {
            String l = left.precedence < precedence ? "(" + left.sql + ")" : left.sql;
            String r = right.precedence < precedence ? "(" + right.sql + ")" : right.sql;
            return new FormulaExpr(precedence, l + " " + op + " " + r);
        }

        private FormulaToken peek() {
            return tokens.get(pos);
        }

        private FormulaToken next() {
            FormulaToken token = tokens.get(pos);
            if (token.type != FormulaToken.Type.END) {
                pos++;
            }
            return token;
        }

        private void expect(FormulaToken.Type type, String display) {
            if (peek().type != type) {
                throw syntax("缺少 " + display);
            }
            next();
        }

        private BizException syntax(String detail) {
            return nodeError(node, "FORMULA_SYNTAX", "Formula 表达式语法错误：" + detail);
        }

        private static boolean isIdentStart(char c) {
            return Character.isLetter(c) || c == '_';
        }

        private static boolean isIdentPart(char c) {
            return Character.isLetterOrDigit(c) || c == '_';
        }

        private static boolean hasControlChar(String value) {
            for (int i = 0; i < value.length(); i++) {
                if (value.charAt(i) < 0x20) {
                    return true;
                }
            }
            return false;
        }
    }

    // -------------------------------------------------------- projections

    /** 显式列出上游逻辑输出列，避免把中间表的隐藏列 __dm_rowid 带进下游。 */
    private String logicalProjection(DagNode up, String alias, Dag dag, long flowId,
                                     Set<String> missing, Identifiers.QuoteStyle q) {
        if (up == null) {
            return alias == null ? "*" : Identifiers.quote(alias, q) + ".*";
        }
        List<OutputColumn> cols = outputColumns(up, dag, flowId, missing, 0);
        if (cols.isEmpty()) {
            return alias == null ? "*" : Identifiers.quote(alias, q) + ".*";
        }
        List<String> refs = new ArrayList<>();
        for (OutputColumn c : cols) {
            refs.add(Identifiers.ref(alias, c.getName(), q));
        }
        return String.join(",\n  ", refs);
    }

    private String joinProjection(DagNode left, String la, DagNode right, String ra,
                                  Dag dag, long flowId, Set<String> missing,
                                  Identifiers.QuoteStyle q) {
        if (left == null && right == null) {
            return "*";
        }
        List<OutputColumn> leftCols = left == null ? new ArrayList<>()
                : outputColumns(left, dag, flowId, missing, 0);
        List<OutputColumn> rightCols = right == null ? new ArrayList<>()
                : outputColumns(right, dag, flowId, missing, 0);
        List<String> names = naturalJoinNames(leftCols, rightCols);
        List<String> parts = new ArrayList<>();
        int index = 0;
        for (OutputColumn c : leftCols) {
            parts.add(Identifiers.ref(la, c.getName(), q) + " AS "
                    + Identifiers.quote(names.get(index++), q));
        }
        for (OutputColumn c : rightCols) {
            parts.add(Identifiers.ref(ra, c.getName(), q) + " AS "
                    + Identifiers.quote(names.get(index++), q));
        }
        return String.join(",\n  ", parts);
    }

    /**
     * Join 自然输出列名：先左后右；右流与左侧同名（大小写不敏感）时加 b_ 前缀，
     * 仍冲突则追加 _2/_3…。outputColumns 与 joinProjection 共用此规则。
     */
    private static List<String> naturalJoinNames(List<OutputColumn> leftCols,
                                                 List<OutputColumn> rightCols) {
        List<String> names = new ArrayList<>();
        Set<String> used = new LinkedHashSet<>();
        for (OutputColumn c : leftCols) {
            names.add(uniqueColumnName(c.getName(), used));
        }
        for (OutputColumn c : rightCols) {
            String base = used.contains(c.getName().toLowerCase(Locale.ROOT))
                    ? "b_" + c.getName() : c.getName();
            names.add(uniqueColumnName(base, used));
        }
        return names;
    }

    private static String uniqueColumnName(String base, Set<String> used) {
        String name = base;
        int suffix = 2;
        while (!used.add(name.toLowerCase(Locale.ROOT))) {
            name = base + "_" + suffix++;
        }
        return name;
    }

    // ------------------------------------------------------------- tables

    private String tableOf(DagNode node, Dag dag, long flowId, Set<String> missing) {
        if ("source".equals(node.type())) {
            String table = sourceTable(node, flowId);
            if (table == null) {
                missing.add(node.id());
                return "<missing_upstream>";
            }
            return table;
        }
        if ("sink".equals(node.type())) {
            missing.add(node.id());
            return "<missing_upstream>";
        }
        return nameSanitizer.middleTable(flowId, node.id());
    }

    private String sourceTable(DagNode node, long flowId) {
        Long dsId = node.longValue("dataSourceId");
        String table = node.text("tableName", null);
        if (dsId == null || table == null || table.trim().isEmpty()) {
            return null;
        }
        DirectSource direct = directSource(node);
        if (direct != null) {
            // Doris 不接受派生表后再接第二个别名（...) alias AS other）；别名由下游 FROM 统一追加。
            return "(\n" + direct.select + "\n)";
        }
        if (sourceTableNameService != null) {
            return sourceTableNameService.resolve(flowId, dsId, table.trim());
        }
        String stable = nameSanitizer.stableSuffix(
                flowId + "|" + dsId + "|" + table.trim().toLowerCase(Locale.ROOT));
        return nameSanitizer.flowSourceTable(flowId, table.trim(), stable);
    }
}
