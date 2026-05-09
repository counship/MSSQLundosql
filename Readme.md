# MSSQLundosql

SQL Server 数据库事务日志回滚工具 - 基于 fn_dblog 函数分析事务日志，生成回滚 SQL 脚本。

## 功能特性

- **数据库连接**：支持 SQL Server 连接配置
- **日志分析**：通过 fn_dblog 函数读取事务日志
- **操作筛选**：支持按 INSERT/UPDATE/DELETE 操作类型筛选
- **回滚脚本生成**：自动生成对应的 Undo SQL 语句
  - INSERT → DELETE
  - DELETE → INSERT
  - UPDATE → 反向 UPDATE
- **脚本下载**：支持下载可执行脚本（带 TRY-CATCH 错误处理）和完整脚本
- **跨平台支持**：支持 Windows、Linux、macOS

## 项目结构

```
MSSQLundosql-1.0/
├── cmd/
│   ├── MSSQLundosql/          # 命令行版本
│   │   └── main.go
│   └── MSSQLundosql-web/      # Web 版本
│       └── main.go
├── dblog/                     # 核心日志分析引擎
│   ├── database_log_analyzer.go
│   ├── dml_parse.go
│   ├── types.go
│   └── ...
├── go.mod
└── go.sum
```

## 快速开始

### Web 版本

**运行服务：**
```bash
# 设置端口（可选，默认 8080）
export PORT=8081

# 启动服务
go run cmd/MSSQLundosql-web/main.go
```

**访问地址：** http://localhost:8081

**使用步骤：**
1. 填写数据库连接信息（服务器、端口、数据库名、用户名、密码）
2. 点击"连接数据库"
3. 选择操作类型（可选：INSERT/UPDATE/DELETE）
4. 设置时间范围，点击"分析日志"
5. 选择需要回滚的记录
6. 点击"生成回滚脚本"
7. 复制或下载生成的 SQL 脚本

### 命令行版本

```bash
go run cmd/MSSQLundosql/main.go \
  -server 127.0.0.1 \
  -database mydb \
  -user sa \
  -password your_password \
  -table Employees \
  -start "2026-05-06 00:00:00" \
  -end "2026-05-06 23:59:59"
```

### Windows 可执行文件

下载 `MSSQLundosql-web.exe` 后直接双击运行，打开浏览器访问 http://localhost:8080

如需修改端口：
```cmd
set PORT=8081
MSSQLundosql-web.exe
```

## 技术栈

- **Go 1.21+**
- **Gin Web 框架**
- **mssql 数据库驱动**

## 注意事项

- 本工具仅生成回滚脚本，不会直接执行任何数据库操作
- 使用前请务必在测试环境验证脚本
- 建议在非高峰期进行回滚操作
- 确保有足够的权限读取事务日志

## License

MIT License
