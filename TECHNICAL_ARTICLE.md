# MSSQLundosql 技术实现详解：从事务日志到回滚脚本

## 前言

在数据库运维工作中，数据误操作几乎是每个DBA都会遇到的问题。当开发人员执行了一条 `DELETE` 或 `UPDATE` 却没有加 `WHERE` 条件时，如何快速恢复数据？本文介绍一个开源工具 **MSSQLundosql**，它通过分析 SQL Server 事务日志，自动生成回滚 SQL 语句。

项目地址：https://github.com/counship/MSSQLundosql

---

## 一、核心原理：SQL Server 事务日志

### 1.1 日志记录机制

SQL Server 采用 Write-Ahead Logging (WAL) 机制，所有数据修改都会先记录到事务日志，然后再应用到数据页。这种设计保证了事务的 ACID 特性，同时也为我们提供了"后悔药"的可能。

事务日志中记录了每一条数据变更的详细信息，包括：
- 操作的 LSN（Log Sequence Number）
- 事务 ID
- 操作类型（INSERT/UPDATE/DELETE）
- 涉及的页面和槽位
- 修改前后的二进制数据

### 1.2 fn_dblog 函数

`fn_dblog` 是 SQL Server 的一个未公开函数，可以读取活动事务日志：

```sql
SELECT * FROM fn_dblog(NULL, NULL)
WHERE [Begin Time] >= '2026-05-06 00:00:00'
  AND [End Time] <= '2026-05-06 23:59:59'
```

返回的关键字段包括：

| 字段 | 说明 |
|------|------|
| Current LSN | 日志序列号，唯一标识每条记录 |
| Transaction ID | 事务ID，关联同一事务的所有操作 |
| Operation | 操作类型 |
| AllocUnitName | 操作涉及的表（格式：database.schema.table） |
| RowLog Contents 0-5 | 二进制日志数据 |
| Page ID | 页面ID |
| Slot ID | 槽位ID |

### 1.3 三种操作类型

日志中的操作类型映射到我们熟悉的 SQL：

| 日志操作 | 生成 Redo SQL | 生成 Undo SQL |
|----------|---------------|---------------|
| LOP_INSERT_ROWS | INSERT | DELETE |
| LOP_DELETE_ROWS | DELETE | INSERT |
| LOP_MODIFY_ROWS | UPDATE | 反向 UPDATE |

---

## 二、核心技术实现

### 2.1 整体架构

```
┌─────────────────────────────────────────────────────┐
│                   Web 界面 (Gin + HTML/JS)          │
├─────────────────────────────────────────────────────┤
│                  API 层 (Go Gin)                   │
│  ┌──────────┐  ┌──────────┐  ┌──────────────────┐  │
│  │ Connect  │  │ Analyze  │  │ GenerateRollback │  │
│  └──────────┘  └──────────┘  └──────────────────┘  │
├─────────────────────────────────────────────────────┤
│               日志分析引擎 (dblog/)                 │
│  ┌──────────────┐  ┌────────────────────────────┐  │
│  │ ReadLog      │  │ AnalyzeLog                 │  │
│  │ fn_dblog查询  │  │ 二进制数据解析 + SQL生成    │  │
│  └──────────────┘  └────────────────────────────┘  │
├─────────────────────────────────────────────────────┤
│            数据库连接层 (mssql driver)               │
└─────────────────────────────────────────────────────┘
```

### 2.2 读取日志

核心代码位于 `database_log_analyzer.go`：

```go
func (a *DatabaseLogAnalyzer) ReadLog(startTime, endTime, objectName string) ([]DatabaseLog, error) {
    // 构建 fn_dblog 查询
    sql := `SELECT [Current LSN], [Transaction ID], [Begin Time], [End Time],
                   [Operation], [AllocUnitName], [Page ID], [Slot ID],
                   [RowLog Contents 0], [RowLog Contents 1], [RowLog Contents 2],
                   [RowLog Contents 3], [RowLog Contents 4], [RowLog Contents 5]
            FROM fn_dblog(@start, @end)
            WHERE [Transaction SID] != 0x01`

    // 执行查询并解析结果
    rows, err := a.DB.QueryContext(ctx, sql, startTime, endTime)
    // ...
}
```

关键点：
- 使用参数化查询传递时间范围
- 过滤系统事务（`Transaction SID != 0x01`）
- 支持按表名过滤（从 `AllocUnitName` 提取）

### 2.3 二进制数据解析

这是整个项目最复杂的部分。SQL Server 的 `RowLog Contents` 字段存储的是修改行的二进制数据，格式如下：

```
┌────────┬─────────────┬─────────────┬──────────────┐
│ 状态码  │ Null位图    │ 定长数据区   │ 变长数据区    │
│ (2字节) │ (变长)      │ (变长)       │ (变长)        │
└────────┴─────────────┴─────────────┴──────────────┘
```

**状态码（Status Bits）**：
- 前2字节标识行的状态
- 包含列数信息和行版本信息

**Null位图**：
- 每列占1位，1表示NULL，0表示有值
- 用于处理允许NULL的列

**定长数据**：
- 按列定义顺序紧凑排列
- 需要知道每列的数据类型和长度

**变长数据**：
- 每列2字节的偏移量 + 实际数据
- 复杂类型（TEXT、IMAGE）可能指向其他页面

解析函数 `TranslateData` 的核心逻辑：

```go
func (d *DBLOGDML) TranslateData(data []byte, columns []TableColumn) {
    // 1. 解析状态码，获取列数
    index := 4
    sAllColumnCount := int16(binary.LittleEndian.Uint16(data[2:4]))

    // 2. 解析 Null 位图
    sNullStatusLength := int16(math.Ceil(float64(sAllColumnCount) / 8.0))
    // ...

    // 3. 解析定长列
    for _, c := range columns {
        if !c.IsVarLenDataType {
            // 根据数据类型解析
            switch c.DataType {
            case SqlDbTypeInt:
                c.Value = int32(binary.LittleEndian.Uint32(data[index:]))
            case SqlDbTypeDateTime:
                c.Value = translateDateTime(data, index)
            // ... 其他类型
            }
        }
    }

    // 4. 解析变长列
    // ...
}
```

### 2.4 UPDATE 操作的特殊性

UPDATE 操作比 INSERT/DELETE 复杂得多，因为它需要：
1. 获取修改前的完整行数据
2. 获取修改后的完整行数据
3. 对比差异，生成反向 UPDATE

代码中使用了 `DBCC PAGE` 命令从数据页读取完整行：

```go
func (d *DBLOGDML) GetMR1(ctx context.Context, session *DBSession,
    operation, pageID, allocUnitId string, ...) ([]byte, error) {

    // 解析 PageID 获取文件号和页号
    parts := strings.Split(pageID, ":")
    fileID := parseHexInt(parts[0])
    pageNum := parseHexInt(parts[1])

    // 执行 DBCC PAGE 获取页面数据
    dbcc := fmt.Sprintf("DBCC PAGE('%s',%d,%d,3)...", d.DatabaseName, fileID, pageNum)
    // ...
}
```

### 2.5 各类数据类型的解析

项目支持 30+ 种 SQL Server 数据类型，关键转换函数：

```go
// 日期时间类型
func translateDateTime(data []byte, idx int) string {
    sec := int32(binary.LittleEndian.Uint32(data[idx:]))
    date := time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC)
    date = date.Add(time.Duration(float64(sec)*3.3333333333*float64(time.Millisecond)))
    days := int32(binary.LittleEndian.Uint32(data[idx+4:]))
    date = date.AddDate(0, 0, int(days))
    return date.Format("2006-01-02 15:04:05.000")
}

// 货币类型（8字节，高位在前）
func translateMoney(data []byte, idx int) string {
    // 处理负数（补码）
    // 转换为十进制除以10000
}

// GUID 类型
func translateUniqueIdentifier(data []byte, idx int) string {
    // 按特定顺序重排字节
    return fmt.Sprintf("%02X%02X%02X%02X-%02X%02X-%02X%02X-%02X%02X-%02X%02X%02X%02X%02X%02X", ...)
}
```

### 2.6 Undo SQL 生成

根据操作类型生成对应的回滚语句：

```go
// INSERT -> DELETE
if log.Operation == "LOP_INSERT_ROWS" {
    redoSQL = fmt.Sprintf("INSERT INTO [%s].[%s] VALUES(%s)", ...)
    undoSQL = fmt.Sprintf("DELETE FROM [%s].[%s] WHERE %s", ...)
}

// DELETE -> INSERT
if log.Operation == "LOP_DELETE_ROWS" {
    redoSQL = fmt.Sprintf("DELETE FROM [%s].[%s] WHERE %s", ...)
    undoSQL = fmt.Sprintf("INSERT INTO [%s].[%s] VALUES(%s)", ...)
}

// UPDATE -> 反向 UPDATE
if log.Operation == "LOP_MODIFY_ROWS" {
    redoSQL = fmt.Sprintf("UPDATE [%s].[%s] SET %s WHERE %s", valueList1, whereList1)
    undoSQL = fmt.Sprintf("UPDATE [%s].[%s] SET %s WHERE %s", valueList0, whereList0)
}
```

---

## 三、主键检测与 WHERE 子句

回滚语句必须有 WHERE 条件才能精确定位到要回滚的行。代码按以下优先级确定 WHERE 列：

```go
// 优先使用主键列
for _, col := range d.TableColumns {
    if isPrimaryKey(col) {
        whereList += col.Name + "=" + col.Value
    }
}

// 如果没有主键，使用聚集索引列
for _, col := range d.TableColumns {
    if isClusteredIndex(col) {
        whereList += col.Name + "=" + col.Value
    }
}
```

查询主键的 SQL：

```sql
SELECT COLUMN_NAME
FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
WHERE TABLE_SCHEMA = @schema
  AND TABLE_NAME = @table
  AND CONSTRAINT_NAME LIKE 'PK%'
```

---

## 四、Web 界面设计

### 4.1 技术选型

- **后端**：Go + Gin Web 框架
- **前端**：原生 HTML/CSS/JavaScript（单文件，无依赖）
- **通信**：RESTful API + JSON

### 4.2 API 设计

| 接口 | 方法 | 说明 |
|------|------|------|
| `/api/connect` | POST | 连接数据库 |
| `/api/disconnect` | POST | 断开连接 |
| `/api/analyze` | POST | 分析日志 |
| `/api/generate-rollback` | POST | 生成回滚脚本 |

### 4.3 前端核心逻辑

```javascript
// 连接数据库
async function connectDB() {
    const response = await fetch('/api/connect', {
        method: 'POST',
        body: JSON.stringify({
            server: document.getElementById('server').value,
            database: document.getElementById('database').value,
            user: document.getElementById('username').value,
            password: document.getElementById('password').value
        })
    });
    // ...
}

// 分析日志
async function analyzeLogs() {
    const response = await fetch('/api/analyze', {
        method: 'POST',
        body: JSON.stringify({
            table: tableName,
            operation: operationType,
            start: startTime,
            end: endTime
        })
    });
    currentLogs = await response.json();
    renderLogs();
}

// 生成回滚脚本
async function generateRollback() {
    const selected = getSelectedLogs();
    const response = await fetch('/api/generate-rollback', {
        method: 'POST',
        body: JSON.stringify({ logs: selected })
    });
    generatedSQL = await response.json();
    document.getElementById('sqlPreview').textContent = generatedSQL;
}
```

---

## 五、安全设计

### 5.1 只读操作

本工具**永远不会直接执行任何数据库修改操作**。它只负责：
1. 读取事务日志
2. 生成回滚 SQL
3. 提供下载/复制功能

用户需要自行审阅生成的 SQL 后，手动执行。

### 5.2 可执行脚本包装

生成的脚本包含 TRY-CATCH 错误处理：

```sql
BEGIN TRY
    BEGIN TRANSACTION;

    -- 用户选择的回滚语句

    COMMIT TRANSACTION;
END TRY
BEGIN CATCH
    ROLLBACK TRANSACTION;
    DECLARE @ErrorMessage NVARCHAR(4000);
    SELECT @ErrorMessage = ERROR_MESSAGE();
    RAISERROR(@ErrorMessage, 16, 1);
END CATCH;
```

这样即使执行失败，也不会污染数据。

---

## 六、使用示例

### 场景：误删数据恢复

1. **连接数据库**
   - 服务器：192.168.1.100
   - 数据库：SalesDB
   - 用户：sa

2. **分析日志**
   - 表名：Orders
   - 时间范围：2026-05-06 10:00:00 ~ 2026-05-06 10:30:00
   - 操作类型：DELETE

3. **查看结果**
   - 发现一条 DELETE 记录，删除时间是 10:15:23
   - Undo SQL：`INSERT INTO [dbo].[Orders] ([ID],[CustomerID],[Amount]) VALUES (1001, 'C001', 500.00)`

4. **下载执行**
   - 点击"下载可执行脚本"
   - 在测试环境验证
   - 确认无误后在生产环境执行

---

## 七、局限性

1. **日志截断**：如果日志已被备份截断或进入简单恢复模式，数据可能丢失
2. **大字段**：TEXT、IMAGE 等大型对象可能无法完全解析
3. **加密列**：使用了列级加密的表无法解析
4. **性能**：大量日志时解析速度较慢

---

## 结语

MSSQLundosql 通过深入解析 SQL Server 事务日志的二进制数据，实现了从日志到可执行 SQL 的转换。虽然 SQL Server 本身提供了 `fn_dblog` 函数，但其返回的二进制数据需要大量解析工作。希望本文的分析对你的数据库学习和实际运维工作有所帮助。

项目完全开源，欢迎 Star 和 Pull Request！

---

**参考链接：**
- 项目地址：https://github.com/counship/MSSQLundosql
- SQL Server 官方文档：https://docs.microsoft.com/en-us/sql/relational-databases/sql-server-transaction-log-architecture-and-management-guide
