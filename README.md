# 可视化数据集成平台 · 后端（data-model-backend）

Spring Boot 单体后端。已完成 **M1 数据源域**（CRUD、连通性测试、表/字段元数据查询）与 **M3 编排与物理化**（任务 CRUD、DAG 校验、节点 SQL 预览、MySQL/Doris/DM8/Oracle → Doris 类型映射、Stream Load 同步与中间表物化）。WebSocket 进度推送尚未实现，前端通过轮询执行记录获取状态。

- 元数据库：达梦 DM8（生产使用服务器 `data_model` schema，端口 `25236`）
- 计算库：Doris（MySQL 协议，默认 9030）
- 支持的数据源：`MYSQL`、`DORIS`、`DM8`、`ORACLE`（业务数据源仍可连 MySQL/Doris）

## 1. 技术栈与依赖

| 依赖 | 版本 | 说明 |
|---|---|---|
| JDK | 21 | 编译与运行（已在 Temurin 21.0.13 验证） |
| Spring Boot | 3.5.7 | Web / Validation |
| MyBatis-Plus | 3.5.12 | 元数据 CRUD（`mybatis-plus-spring-boot3-starter`） |
| MySQL Connector/J | 8.0.33 | 业务数据源 MySQL、Doris（`com.mysql:mysql-connector-j`） |
| DmJdbcDriver18 | 8.1.3.62 | 元数据库达梦 DM8、DM8 数据源 |
| Oracle JDBC (ojdbc11) | 23.5.0.24.07 | Oracle 数据源（runtime） |
| Oracle NLS (orai18n) | 23.5.0.24.07 | Oracle 服务端字符集为 ZHS16GBK 等非 Unicode 时必需（runtime） |
| H2 | 2.2.224 | 仅 `local` 配置自测 |
| Maven | 3.6+ | 构建 |

本机 Maven 仓库可通过 `settings.xml` 指向内网仓库；项目本身不依赖私有包。

## 2. 目录结构

```
data-model-backend/
├── pom.xml
├── README.md
└── src/
    ├── main/java/com/datamodel/
    │   ├── DataModelApplication.java
    │   ├── common/          # 统一响应、错误码、异常、AES-GCM、JSON 工具
    │   ├── config/          # AppProperties、MyBatis-Plus、Jackson、CORS
    │   ├── controller/      # DataSourceController
    │   ├── domain/          # DataSourceEntity、SchemaCacheEntity
    │   ├── dto/             # 请求/响应对象
    │   ├── mapper/          # MyBatis-Plus Mapper
    │   ├── service/         # DataSourceService、InspectService、SchemaCacheService
    │   │   └── connector/   # 驱动解析、URL 构建、错误分类、JDBC 元数据读取
    │   ├── engine/          # 执行引擎占位（M3–M4）
    │   └── sql/             # SQL 构建占位（M3–M4）
    └── main/resources/
        ├── application.yml
        ├── application-local.yml   # H2 自测
        └── schema-h2.sql           # 仅 H2 自测建表
    └── test/java/com/datamodel/
        ├── AesGcmCipherTest.java
        ├── JdbcUrlBuilderTest.java
        ├── ConnectionErrorClassifierTest.java
        ├── JdbcMetadataReaderTest.java
        └── DataSourceApiIntegrationTest.java
```

## 3. 环境变量

元数据库与业务数据源连接信息均可由环境变量覆盖；`application.yml` 中的默认值仅供内网自测，生产部署必须覆盖。

| 变量 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| `AES_KEY` | 生产必填 | 内网自测默认值 | 密码加密密钥。32 字节，支持 Base64 或 32 字符原文 |
| `DB_HOST` | 否 | `192.168.10.13` | 元数据库（达梦）主机 |
| `DB_PORT` | 否 | `25236` | 元数据库（达梦）端口 |
| `DB_NAME` | 否 | `data_model` | 元数据库（达梦）schema |
| `DB_USER` | 否 | `data_model` | 元数据库账号 |
| `DB_PASSWORD` | 否 | 内网自测默认值 | 元数据库密码，生产用环境变量覆盖 |
| `SERVER_PORT` | 否 | `8080` | 服务端口 |
| `DB_POOL_MAX` | 否 | `10` | Hikari 最大连接数 |
| `DB_POOL_MIN` | 否 | `2` | Hikari 最小空闲连接数 |
| `SCHEMA_CACHE_TTL_SECONDS` | 否 | `300` | 元数据缓存 TTL（秒） |
| `DS_CONNECT_TIMEOUT_MS` | 否 | `5000` | 被测数据源连接超时（毫秒） |
| `DS_QUERY_TIMEOUT_SECONDS` | 否 | `10` | 被测数据源查询超时（秒） |
| `CORS_ALLOWED_ORIGINS` | 否 | `http://localhost:5173,http://127.0.0.1:5173` | 前端来源白名单，逗号分隔 |
| `DORIS_HOST` | 否 | `192.168.10.13` | Doris FE 主机 |
| `DORIS_HTTP_PORT` | 否 | `8040` | Stream Load HTTP 端口 |
| `DORIS_QUERY_PORT` | 否 | `9030` | Doris MySQL 协议端口 |
| `DORIS_USER` | 是（物化时） | 无 | Doris 账号；未设置时预览仍可用，执行报 `5002` |
| `DORIS_PASSWORD` | 否 | 空 | Doris 密码（内网可空） |
| `DORIS_SCHEMA` | 否 | `data_model` | 物化表所在 schema |
| `DORIS_BATCH_ROWS` | 否 | `100000` | 单次 Stream Load 行数上限 |
| `DORIS_TIMEOUT_SECONDS` | 否 | `600` | Stream Load 超时（秒） |
| `DORIS_RETRY_TIMES` | 否 | `2` | 失败重试次数 |
| `DORIS_INIT_REGISTRY_TABLES` | 否 | `true` | 是否幂等创建 M3 两张协调表 |

生成密钥：

```bash
# Linux / macOS / Git Bash
export AES_KEY="$(openssl rand -base64 32)"
```

```powershell
# Windows PowerShell
$bytes = New-Object byte[] 32
[Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
$env:AES_KEY = [Convert]::ToBase64String($bytes)
```

> `AES_KEY` 必须妥善保管且保持稳定。更换密钥后，已保存的数据源密码将无法解密，需要重新录入密码。

## 4. 构建与启动

需要 **JDK 21**（Spring Boot 3.5.x 不支持 JDK 8）。构建前确认 `JAVA_HOME` 指向 JDK 21：

```bash
export JAVA_HOME=/path/to/jdk-21
mvn -version   # 应显示 Java version: 21.x
mvn clean package
```

Windows（Git Bash / PowerShell）：

```bat
set JAVA_HOME=D:\basic_component\JDK\21
mvn clean package
```

产物：`target/data-model-backend.jar`（运行时同样使用 JDK 21）。

启动（示例，密码由 shell 环境提供，不写进命令历史或文档）：

```bash
export DB_HOST=192.168.10.13
export DB_PORT=25236
export DB_NAME=data_model
export DB_USER=data_model
export DB_PASSWORD='<元数据库密码>'
export AES_KEY='<32 字节密钥>'
java -jar target/data-model-backend.jar
```

Windows CMD：

```bat
set DB_HOST=192.168.10.13
set DB_PORT=25236
set DB_NAME=data_model
set DB_USER=data_model
set DB_PASSWORD=<元数据库密码>
set AES_KEY=<32 字节密钥>
java -jar target\data-model-backend.jar
```

生产部署务必显式设置 `AES_KEY` 并妥善保管；密钥长度不合法时应用启动失败并给出明确提示。

### 离线自测（H2，不连服务器）

```bash
export AES_KEY="$(openssl rand -base64 32)"
java -jar target/data-model-backend.jar --spring.profiles.active=local
```

`local` 配置使用内存 H2（MySQL 兼容模式），自带 `schema-h2.sql`，仅用于接口自测。

## 5. 数据库说明

元数据库表由运维/架构预置，应用**不自动建表**（`spring.sql.init.mode=never`）。达梦结构基线见 `项目管理/架构/schema-dm.sql`（可重复执行），迁移工具见 `项目管理/架构/MigrateMysqlToDm.java`。

当前达梦 `data_model` schema 已存在 15 张表（含流程定义、执行记录、资产、导出等）。历史 MySQL 结构与设计文档存在字段命名差异，后端已按**现有物理表**适配：

| 用途 | 物理表 | 物理字段 | API 字段 |
|---|---|---|---|
| 数据源 | `data_model_data_source` | `default_db` | `dbName` |
| 数据源 | `data_model_data_source` | `status`（`UNKNOWN` / `OK` / `FAIL`） | `lastTestStatus`（`null` / `SUCCESS` / `FAILED`） |
| 元数据缓存 | `data_model_schema_cache` | `fields_json`、`update_time` | 内部使用；`update_time` 作为缓存 TTL 基准 |

**达梦时间戳维护**：DM8 不支持 MySQL 的 `ON UPDATE CURRENT_TIMESTAMP`，因此 9 张业务表（`asset_catalog`、`asset_table`、`data_source`、`export_task`、`flow`、`llm_credential`、`schema_cache`、`sink_watermark`、`table_registry`）的 `create_time` / `update_time` 全部由应用显式写入：

- 实体字段标注 `@TableField(fill = INSERT / INSERT_UPDATE)`，`MetaTimeFillHandler` 在 insert/update 时强制填充（即使实体带了旧值也会覆盖 `update_time`）。
- 纯 `LambdaUpdateWrapper` 更新（不经过实体）一律显式 `.set(...UpdateTime, now)`。
- `schema-dm.sql` 中的触发器保留作为兜底，但代码不依赖触发器。
- 单测见 `MetaTimeFillHandlerTest`；实测：临时数据源/任务重命名后 `update_time` 前进、`create_time` 不变。

> 其余表（流程定义、执行记录、资产、导出、水位线、注册表等）均已在使用。
>
> **M1 评审口径（已定）**：现有物理表是 v1 环境事实源，不修改共享表结构；后端按物理列适配，API 保持契约字段。15 张表的达梦结构与索引见 `项目管理/架构/schema-dm.sql`，历史映射差异见 [`docs/物理表映射.md`](docs/物理表映射.md)。

## 6. 接口

统一前缀 `/api/data-source`，统一响应体：

```json
{ "code": 0, "data": {}, "msg": "" }
```

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/data-source?page=1&size=10&keyword=&type=` | 分页查询，`keyword` 匹配名称 |
| POST | `/api/data-source` | 新增 |
| PUT | `/api/data-source/{id}` | 更新；`password` 为空表示保留原密码 |
| DELETE | `/api/data-source/{id}` | 删除并清理元数据缓存 |
| POST | `/api/data-source/{id}/test` | 测试连接（JDBC `SELECT 1`） |
| GET | `/api/data-source/{id}/tables` | 表列表 |
| GET | `/api/data-source/{id}/tables/{table}/columns` | 字段列表 |

任务与执行接口（v1 契约 §3）：

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/flow?keyword=&page=&size=` | 任务列表 |
| POST | `/api/flow` | 新建任务，返回 `{id}` |
| GET | `/api/flow/{id}` | 任务详情（含 `dagJson`） |
| PUT | `/api/flow/{id}/dag` | 保存画布；环/自环/入线校验失败返回 `4001 {nodeId,reason}` |
| DELETE | `/api/flow/{id}` | 删除任务（清理 `node_field`，保留执行历史） |
| POST | `/api/flow/{id}/run` | 异步执行整任务，返回 202 `{runId}`；已有 RUNNING 返回 `4005` |
| POST | `/api/flow/{id}/node/{nodeId}/run` | 异步执行单节点（含上游），返回 202 `{runId}` |
| POST | `/api/flow/{id}/node/{nodeId}/sql` | **SQL 预览**，返回 `{sql,params,displaySql,dialect,upstreamMissing}` |
| POST | `/api/flow/{id}/node/{nodeId}/data` | **数据预览**（只读），返回 `{columns,rows,total,truncated,...}`；`total` 为不受预览条数限制的结果总数，统计失败时省略 |
| GET | `/api/flow/{id}/runs?page=&size=` | 执行记录列表 |
| GET | `/api/flow-run/{runId}` | 一次执行详情（按拓扑顺序返回节点） |
| GET | `/api/flow-run/{runId}/node/{nodeId}/logs` | 节点 SQL、参数化 SQL 与逐行日志 |

SQL 预览请求体可选：`{ "dialect": "DORIS", "dagJson": { ... } }`；不传 `dagJson` 时读取已保存画布。
`sql` 为参数化版本（唯一可执行），`displaySql` 仅供展示，`upstreamMissing` 为尚未物化的上游节点 ID。

业务错误码：

| code | HTTP | 含义 |
|---|---|---|
| 0 | 200 | 成功 |
| 4000 | 400 | 参数错误 |
| 4002 | 404 | 资源不存在 |
| 4003 | 409 | 名称等唯一约束冲突 |
| 4004 | 400 | 数据源连通失败（含 `errorType`） |
| 5000 | 500 | 内部错误（不返回堆栈） |
| 5001 | 500 | Doris 执行失败 |
| 5002 | 500 | 驱动/解密/连接错误 |

未定义路由统一返回 HTTP 404 + `code=4002`；请求方法不支持返回 HTTP 405 + `code=4000`；均不返回 500 堆栈。

连通失败时 `data` 结构：

```json
{
  "success": false,
  "latencyMs": 5012,
  "errorType": "REFUSED",
  "message": "连接被拒绝，请检查主机、端口与数据库服务"
}
```

`errorType` 取值：`REFUSED`、`AUTH_FAIL`、`DB_NOT_FOUND`、`TIMEOUT`、`DRIVER_MISSING`、`OTHER`。

## 7. curl 验证

以下命令中的数据库密码通过环境变量 `DS_PASSWORD` 传入，请勿直接写进命令或文件。

```bash
BASE=http://127.0.0.1:8080
export DS_PASSWORD='<被测数据库密码>'
```

### 7.1 新增 MySQL 数据源

```bash
curl -s -X POST "$BASE/api/data-source" \
  -H 'Content-Type: application/json' \
  -d '{
    "name":"ods_mysql",
    "type":"MYSQL",
    "host":"192.168.10.13",
    "port":3306,
    "dbName":"data_model",
    "username":"data_model",
    "password":"'"$DS_PASSWORD"'",
    "remark":"本地验证"
  }'
```

返回 `data.id` 即为数据源 ID。

### 7.2 列表

```bash
curl -s "$BASE/api/data-source?page=1&size=10&keyword=ods_mysql"
```

### 7.3 测试连接

```bash
curl -s -X POST "$BASE/api/data-source/1/test"
```

成功返回 `{"code":0,"data":{"success":true,"latencyMs":12,...}}`。
不可达时返回 HTTP 400、`code=4004`，而不是 500 堆栈。

### 7.4 表列表

```bash
curl -s "$BASE/api/data-source/1/tables"
```

### 7.5 字段列表

```bash
curl -s "$BASE/api/data-source/1/tables/data_model_data_source/columns"
```

### 7.6 更新（空密码保留原密码）

```bash
curl -s -X PUT "$BASE/api/data-source/1" \
  -H 'Content-Type: application/json' \
  -d '{
    "name":"ods_mysql",
    "type":"MYSQL",
    "host":"192.168.10.13",
    "port":3306,
    "dbName":"data_model",
    "username":"data_model",
    "password":"",
    "remark":"更新备注"
  }'
```

### 7.7 删除

```bash
curl -s -X DELETE "$BASE/api/data-source/1"
```

### 7.8 Doris 数据源

将 `type` 改为 `DORIS`、`port` 改为 `9030`，其余同上：

```bash
curl -s -X POST "$BASE/api/data-source" \
  -H 'Content-Type: application/json' \
  -d '{
    "name":"ods_doris",
    "type":"DORIS",
    "host":"192.168.10.13",
    "port":9030,
    "dbName":"data_model",
    "username":"data_model",
    "password":"'"$DS_PASSWORD"'"
  }'
```

Doris 表/字段分别使用 `SHOW TABLES`、`SHOW COLUMNS`。

> **Doris 兼容性**：DORIS 数据源的 JDBC URL 默认不附加 `useCursorFetch=true` / `defaultFetchSize`（二者会隐式开启 `useServerPrepStmts`，在 Doris 2.1.10 上触发 FE `ArrayIndexOutOfBoundsException`）；MYSQL 数据源保持原默认值，确有需要可通过 `extraParams` 显式开启。Doris 侧按前缀查表不使用 `LIKE ... ESCAPE`（2.1.10 不支持），前缀中的 `_` / `%` 仍按默认反斜杠规则转义。
>
> 节点 SQL 生成按计算层版本自动选择写法：启动后通过 `SELECT @@version_comment` 探测并缓存 5 分钟（`DorisVersionService`）。4.x 的列转行使用多数组 `UNNEST(arr1, arr2) AS t(a,b)`；2.1.x 不支持该写法，自动降级为每个值字段一个 `SELECT ... UNION ALL`。分段拆行统一使用 `ARRAY(CAST(NULL AS STRING))` 而非 `ARRAY(NULL)`，避免 2.1.x 无法推断数组元素类型。版本探测失败时按 4.x 语法处理。

### 7.9 Oracle 数据源

Oracle 使用 service name 连接：`defaultDb` 填 service name（如 `ORCLPDB1`），URL 形如 `jdbc:oracle:thin:@//host:1521/ORCLPDB1`。schema 解析顺序为 `extraParams.schema` → 用户名大写；**不会**把 service name 当作 schema。连通性测试使用 `SELECT 1 FROM DUAL`，元数据通过 `DatabaseMetaData` 读取，源表预览分页使用 `FETCH FIRST n ROWS ONLY`。

```bash
curl -s -X POST "$BASE/api/data-source" \
  -H 'Content-Type: application/json' \
  -d '{
    "name":"ods_oracle",
    "type":"ORACLE",
    "host":"192.168.10.20",
    "port":1521,
    "dbName":"ORCLPDB1",
    "username":"scott",
    "password":"'"$DS_PASSWORD"'",
    "extraParams":"{\"schema\":\"APP\"}"
  }'
```

运行时已引入与 ojdbc11 同版本的 `com.oracle.database.nls:orai18n`：Oracle 服务端字符集为 ZHS16GBK 等非 Unicode 时，驱动必须依赖该包做 NLS 转换，缺失会报 `ORA-17056: Non-supported character set`。

当前环境没有现网 Oracle 实例：URL/驱动/元数据/分页由单测覆盖（`JdbcUrlBuilderTest`、`JdbcConnectorOracleMetadataTest`、`SourceSchemaResolverTest`、`NodeDataServiceLimitClauseTest`），驱动可加载并真实发起连接（无监听时报 `ORA-12541`）；真实 Oracle 同步待有实例后补验。

## 8. 安全设计

- 数据源密码 **AES-256-GCM** 加密后存储：随机 12 字节 IV、128-bit tag，密文格式 `v1:<iv_base64>:<ciphertext+tag_base64>`。
- 密码为只写字段：新增/更新接收，查询、详情、测试连接等任何响应均不返回；日志不打印密码与 SQL 参数。
- 生产环境数据库连接信息通过环境变量注入；配置中的默认值仅用于内网自测，部署时必须覆盖。
- 表名参数使用白名单校验（`[A-Za-z0-9_$]+`），JDBC URL 附加参数仅允许受限键名与标量值，降低注入风险。
- 统一异常处理不向客户端返回堆栈。
- CORS 仅放行配置的前端来源。

## 9. 测试

```bash
mvn test
```

全量单测 363 个全部通过（`mvn clean package`）。本轮新增：

- `MetaTimeFillHandlerTest`：insert 填充、显式 create_time 保留、update_time 强制覆盖旧值、无该字段的实体不受影响。
- `JdbcUrlBuilderTest`：MYSQL 保留 cursor fetch、DORIS 默认不附加、extraParams 可显式开启、Oracle service-name URL 且不泄露密码。
- `SourceSchemaResolverTest`：Oracle `extraParams.schema` 优先、用户名大写兜底、非法 JSON 降级、非 Oracle 保持 defaultDb。
- `JdbcConnectorOracleMetadataTest`：H2 Oracle 模式验证 Oracle 分支走 `DatabaseMetaData`，service name 不被当作 schema。
- `DorisClientPrefixSqlTest`：前缀 SQL 无 `ESCAPE`，`_` / `%` / `\` 正确转义。
- `NodeDataServiceLimitClauseTest`：Oracle 使用 `FETCH FIRST n ROWS ONLY`，其他方言保持 `LIMIT n`。
- `TypeMappingRegistryTest` 已覆盖 Oracle `NUMBER/VARCHAR2/DATE/TIMESTAMP/CLOB` → Doris 映射。

真实链路验证（MySQL `testdb` → Doris `data_model`，Stream Load 两次执行）结果见交付说明；验证用表在完成后已清理。

## 9.1 同步/导出失败日志

失败时保留 console 单行可检索日志（不落大文件、不打印口令/密钥）：

- 读取/统计/拉数：`[SYNC-FAIL] flow=.. run=.. node=.. table=schema.table ds=.. type=.. host=host:port stage=READ_COLUMNS|COUNT_ROWS|STREAM_ROWS columns=.. sqlState=.. vendorCode=.. exClass=.. msg=.. sql=..`，随后 `[SYNC-FAIL-STACK]` 打完整堆栈；字段序列化失败为 `[SYNC-SERIALIZE-FAIL]`（含行号、源/目标列名、值摘要 200 字符）。
- Stream Load：`[SYNC-BATCH-FAIL]`（目标表、label、批次、行数/字节、HTTP 状态、Status/Message、ErrorURL），`[SYNC-BATCH-BODY]`（响应体截断 2KB）、`[SYNC-BATCH-ROWS]`（前 1–3 行 JSON 截断）、`[SYNC-BATCH-STACK]`。
- 整表导出：`[EXPORT-SUBMIT-FAIL]`、`[EXPORT-POLL-FAIL]`、`[EXPORT-JOB-FAILED]`（含 task/table/label/jobId/state/SHOW EXPORT ErrorMsg 与堆栈）。
- 用户侧 API 错误文案与契约不变。

## 10. 已知问题与未完成项

1. **`AES_KEY` 必须保持稳定**：更换后已存数据源密码无法解密，需逐个重新录入密码。
2. **Oracle 未连真实实例**：类型映射、URL、驱动、元数据与分页有单测；本环境无 Oracle 服务，真实连接仅验证到驱动加载/`ORA-12541`，同步链路待有实例后补验。DM8 元数据与数据源已在 192.168.10.13 实测。
3. **物理表与设计 DDL 不一致**：详见第 5 节；M3 新增的 `data_model_table_registry`、`data_model_sync_log` 见 `docs/schema-m3.sql`，应用只幂等建新表，不改既有表。
4. **WebSocket 进度推送未实现**：执行状态通过 `GET /api/flow-run/{runId}` 轮询。
5. **执行日志批量写入**：`RunLogService` 先写内存缓冲，默认每 5 秒合并一次 Stream Load（`app.run-log.flush-interval-ms`，可用环境变量 `APP_RUN_LOG_FLUSH_INTERVAL_MS` 覆盖）；缓冲为空不发起导入，停机前会兜底刷出。日志可见性因此最多延迟一个刷写周期。
6. 登录鉴权、操作审计未实现（v1 规划默认无登录）。
