# Calculator 算子 → Doris 实现对照表（R2）

- 核对日期：2026-11-19
- 核对对象：`SqlBuilderFactory.calculatorExpression`（Calculator 节点全部 56 个算子）
- 实测环境：Doris（MySQL 协议 `192.168.10.13:9030`，`SELECT VERSION()` 返回协议版本 5.7.99，服务端为 Doris 4.x）
- 实测方式：逐条执行表中 Doris 表达式（64 条 SQL 用例，含边界），并在临时流程（source → calculator，14 个算子）中做端到端运行与结果表校验。
- 结论：**56 个算子全部可用，无删除**。其中 9 个算子替换为 Doris 等价实现，其余保持原生函数。

## 1. 完整对照表

| # | 算子 | 生成实现 | 结论 | 实测示例 → 输出 |
|---|---|---|---|---|
| 1 | `ADD` | `a + b` | 保留（原生） | `19.09 + 19.09` → `38.18`（流程实测） |
| 2 | `SUBTRACT` | `a - b` | 保留（原生） | `5 - 2` → `3` |
| 3 | `MULTIPLY` | `a * b` | 保留（原生） | `3 * 4` → `12` |
| 4 | `DIVIDE` | `a / b` | 保留（原生） | `7 / 2` → `3.5`；`7 / 0` → `NULL` |
| 5 | `MOD` | `a % b` | 保留（原生） | `7 % 3` → `1`；`7 % 0` → `NULL` |
| 6 | `ADD3` | `a + b + c` | 保留（原生） | `1 + 2 + 3` → `6` |
| 7 | `MULTIPLY3` | `a * b * c` | 保留（原生） | `2 * 3 * 4` → `24` |
| 8 | `AVG3` | `(a + b + c) / 3` | 保留（原生） | `(1 + 2 + 3) / 3` → `2.0` |
| 9 | `MIN` | `LEAST(a, b)` | 替换（Doris 无标量 `MIN(a,b)`，`LEAST` 等价） | `LEAST(3, 5)` → `3` |
| 10 | `MAX` | `GREATEST(a, b)` | 替换（Doris 无标量 `MAX(a,b)`，`GREATEST` 等价） | `GREATEST(3, 5)` → `5` |
| 11 | `ROUND` | `ROUND_BANKERS(a[, b])` | 替换（半偶舍入，Doris 4.x 原生） | `2.5`→`2`；`3.5`→`4`；`-2.5`→`-2`；`1.225,2`→`1.22`；`1234.5,-2`→`1200` |
| 12 | `STDROUND` | `ROUND(a[, b])` | 保留（原生，四舍五入/半远离零） | `2.5`→`3`；`-2.5`→`-3`；`1.225,2`→`1.23`；`1234.5,-2`→`1200` |
| 13 | `CEIL` | `CEIL(a)` | 保留（原生） | `CEIL(2.1)` → `3` |
| 14 | `FLOOR` | `FLOOR(a)` | 保留（原生） | `FLOOR(2.9)` → `2` |
| 15 | `NVL` | `IFNULL(a, b)` | 替换（Doris 无 `NVL`，`IFNULL` 等价） | `IFNULL(NULL, 9)` → `9`；`IFNULL(5, 9)` → `5` |
| 16 | `DATE_ADD_DAYS` | `DATE_ADD(a, INTERVAL b DAY)` | 保留（原生） | `2024-01-31 10:20:30 + 1天` → `2024-02-01 10:20:30` |
| 17 | `DATE_ADD_MONTHS` | `DATE_ADD(a, INTERVAL b MONTH)` | 保留（原生） | `2024-01-31 10:20:30 + 1月` → `2024-02-29 10:20:30` |
| 18 | `DATE_ADD_HOURS` | `DATE_ADD(a, INTERVAL b HOUR)` | 保留（原生） | `+2小时` → `2024-01-31 12:20:30` |
| 19 | `DATE_ADD_MINUTES` | `DATE_ADD(a, INTERVAL b MINUTE)` | 保留（原生） | `+30分钟` → `2024-01-31 10:50:30` |
| 20 | `DATE_ADD_SECONDS` | `DATE_ADD(a, INTERVAL b SECOND)` | 保留（原生） | `+45秒` → `2024-01-31 10:21:15` |
| 21 | `DATE_SUB_DAYS` | `DATE_SUB(a, INTERVAL b DAY)` | 保留（原生） | `-1天` → `2024-01-30 10:20:30` |
| 22 | `DATE_SUB_MONTHS` | `DATE_SUB(a, INTERVAL b MONTH)` | 保留（原生） | `-1月` → `2023-12-31 10:20:30` |
| 23 | `DATE_SUB_HOURS` | `DATE_SUB(a, INTERVAL b HOUR)` | 保留（原生） | `-2小时` → `2024-01-31 08:20:30` |
| 24 | `DATE_SUB_MINUTES` | `DATE_SUB(a, INTERVAL b MINUTE)` | 保留（原生） | `-30分钟` → `2024-01-31 09:50:30` |
| 25 | `DATE_SUB_SECONDS` | `DATE_SUB(a, INTERVAL b SECOND)` | 保留（原生） | `-45秒` → `2024-01-31 10:19:45` |
| 26 | `DATE_DIFF_DAYS` | `DATEDIFF(a, b)` | 保留（原生，结果 = a − b） | `DATEDIFF('2024-03-01','2024-01-31')` → `30`；反向 → `-60` |
| 27 | `DATE_DIFF_HOURS` | `TIMESTAMPDIFF(HOUR, b, a)` | 替换（Doris 无专用差值函数，`TIMESTAMPDIFF` 等价） | `2024-01-01 00:00 → 05:30` → `5` |
| 28 | `DATE_DIFF_MINUTES` | `TIMESTAMPDIFF(MINUTE, b, a)` | 替换（同上） | 同上 → `330` |
| 29 | `DATE_DIFF_SECONDS` | `TIMESTAMPDIFF(SECOND, b, a)` | 替换（同上） | 同上 → `19800`；反向 → 负值 |
| 30 | `YEAR_OF_DATE` | `YEAR(a)` | 保留（原生） | `'2024-03-15'` → `2024` |
| 31 | `MONTH_OF_DATE` | `MONTH(a)` | 保留（原生） | `'2024-03-15'` → `3` |
| 32 | `DAY_OF_MONTH` | `DAY(a)` | 保留（原生） | `'2024-03-15'` → `15` |
| 33 | `DAY_OF_WEEK` | `DAYOFWEEK(a)` | 保留（原生，**周日=1**，周六=7） | `'2024-03-15'(周五)` → `6`；`'2024-03-17'(周日)` → `1` |
| 34 | `DAY_OF_YEAR` | `DAYOFYEAR(a)` | 保留（原生） | `'2024-03-15'` → `75` |
| 35 | `WEEK_OF_YEAR` | `WEEKOFYEAR(a)` | 替换（旧 `WEEK()` 为周日制、`2024-01-01` 返回 0；改为 **ISO 周**，周一为周首，范围 1–53） | `'2024-01-01'` → `1`；`'2023-01-01'` → `52`；`'2023-12-31'` → `52` |
| 36 | `QUARTER_OF_DATE` | `QUARTER(a)` | 保留（原生） | `'2024-03-15'` → `1` |
| 37 | `HOUR_OF_DAY` | `HOUR(a)` | 保留（原生） | `'2024-01-31 10:20:30'` → `10` |
| 38 | `MINUTE_OF_HOUR` | `MINUTE(a)` | 保留（原生） | → `20` |
| 39 | `SECOND_OF_MINUTE` | `SECOND(a)` | 保留（原生） | → `30` |
| 40 | `DATE_FORMAT` | `DATE_FORMAT(a, b)` | 保留（原生；`%Y %m %d %H %i %s %e %c` 等掩码实测可用） | `'%Y-%m-%d'`→`2024-03-15`；`'%Y%m%d'`→`20240315`；`'%d/%m/%Y'`→`15/03/2024`；`'%H:%i'`→`10:20` |
| 41 | `DATE_PARSE` | `STR_TO_DATE(a, b)` | 替换（Doris 无 `DATE_PARSE`） | `('2024-03-15','%Y-%m-%d')` → `2024-03-15`；非法输入 → `NULL` |
| 42 | `UPPER` | `UPPER(a)` | 保留（原生） | `'aBc'` → `ABC` |
| 43 | `LOWER` | `LOWER(a)` | 保留（原生） | `'aBc'` → `abc` |
| 44 | `INITCAP` | `INITCAP(a)` | 保留（原生） | `'hello world'` → `Hello World` |
| 45 | `TRIM` | `TRIM(a)` | 保留（原生） | `'  x  '` → `'x'` |
| 46 | `LTRIM` | `LTRIM(a)` | 保留（原生） | `'  x  '` → `'x  '` |
| 47 | `RTRIM` | `RTRIM(a)` | 保留（原生） | `'  x  '` → `'  x'` |
| 48 | `LENGTH` | `LENGTH(a)` | 保留（原生，**按字节计数**，与 MySQL `LENGTH` 一致） | `'abc'` → `3`；`'中文a'` → `7`（UTF-8 中文 3 字节） |
| 49 | `SUBSTRING` | `SUBSTRING(a, b, c)` | 保留（原生，**起始位置 1**） | `('abcdef',2,3)` → `bcd` |
| 50 | `LEFT` | `LEFT(a, b)` | 保留（原生） | `('abcdef',3)` → `abc` |
| 51 | `RIGHT` | `RIGHT(a, b)` | 保留（原生） | `('abcdef',3)` → `def` |
| 52 | `REPLACE` | `REPLACE(a, b, c)` | 保留（原生） | `('a-b-c','-','_')` → `a_b_c` |
| 53 | `CONCAT2` | `CONCAT(a, b)` | 保留（原生） | `('a','b')` → `ab` |
| 54 | `CONCAT3` | `CONCAT(a, b, c)` | 保留（原生） | `('a','b','c')` → `abc` |
| 55 | `LPAD` | `LPAD(a, b, c)` | 保留（原生） | `('7',3,'0')` → `007` |
| 56 | `RPAD` | `RPAD(a, b, c)` | 保留（原生） | `('7',3,'0')` → `700` |

## 2. 参数与输出约定（供前端裁剪列表）

- A 参数固定取上游字段；B/C 由 `argBType`/`argCType` 选择 `FIELD` 或 `LITERAL`（缺省值见 `CALC_SPECS`）。
- `ROUND`、`STDROUND` 的 B 可省略（只保留 A 即整数舍入）。
- `DATE_ADD_*`、`DATE_SUB_*`、`DATE_FORMAT`、`DATE_PARSE` 的 B/C 为常量（`LITERAL`），`DATE_FORMAT`/`DATE_PARSE` 的格式掩码必须非空。
- `SUBSTRING`、`REPLACE`、`LPAD`、`RPAD` 的 B/C 为常量。
- 输出类型由 `returnType` 指定；未指定时按类别默认（数值 `DOUBLE`、日期位移 `DATETIME`、日期差 `BIGINT`、日期提取 `INT`、字符串 `VARCHAR(255)`、`LENGTH` 为 `BIGINT`）。
- Doris `VARCHAR(n)` 的 n 为**字节**上限：中文等多字节字符需按字节放大长度，否则 Stream Load 会报 `the length of input is too long than schema`（集成测试中已遇到并确认）。

## 3. 下线情况

- **无算子删除**，前端现有 56 项均保留。
- 历史配置若出现未登记算子，DAG 校验会明确拒绝：`Calculator 不支持的运算：<算子>`（`CALC_OPERATION_INVALID`），不会静默透传。

## 4. 实测证据

- 逐条 SQL：`r2_verify.py` 共 64 条用例，63 PASS（另 1 条为旧实现对比 `WEEK('2024-01-01')=0`，用于证明替换必要性），无 ERROR。
- 集成流程：临时 flow（source `qa_orders` → calculator 14 个算子）运行成功（run 206，2000 行），结果表抽样验证 `amt_plus=38.18`、`amt_ceil=20.0`、`ts_day=+1 天`、`status3='VOI'`、`city_len=6`（中文按字节）、`ts_wk=1`、`pad_city` 正确；测试 flow 与 Doris 表已删除。
