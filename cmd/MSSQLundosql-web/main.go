package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"MSSQLundosql/dblog"
)

var dbAnalyzer *dblog.DatabaseLogAnalyzer
var dbConnection string

func main() {
	gin.SetMode(gin.ReleaseMode)
	r := gin.Default()

	r.Use(corsMiddleware())

	r.GET("/", serveIndex)

	api := r.Group("/api")
	{
		api.POST("/connect", handleConnect)
		api.POST("/disconnect", handleDisconnect)
		api.POST("/analyze", handleAnalyze)
		api.POST("/generate-rollback", handleGenerateRollback)
		api.GET("/health", handleHealth)
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	log.Printf("🚀 MSSQLundosql Web 服务启动成功!")
	log.Printf("📍 请访问: http://localhost:%s", port)
	log.Printf("按 Ctrl+C 停止服务")

	if err := r.Run(":" + port); err != nil {
		log.Fatalf("服务启动失败: %v", err)
	}
}

func corsMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Writer.Header().Set("Access-Control-Allow-Origin", "*")
		c.Writer.Header().Set("Access-Control-Allow-Credentials", "true")
		c.Writer.Header().Set("Access-Control-Allow-Headers", "Content-Type, Content-Length, Accept-Encoding, X-CSRF-Token, Authorization, accept, origin, Cache-Control, X-Requested-With")
		c.Writer.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS, GET, PUT, DELETE")

		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(204)
			return
		}

		c.Next()
	}
}

func handleConnect(c *gin.Context) {
	var req struct {
		Server   string `json:"server" binding:"required"`
		Port     int    `json:"port"`
		Database string `json:"database" binding:"required"`
		User     string `json:"user" binding:"required"`
		Password string `json:"password"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"success": false, "error": err.Error()})
		return
	}

	if req.Port == 0 {
		req.Port = 1433
	}

	dbConnection = fmt.Sprintf("server=%s;database=%s;user id=%s;password=%s",
		req.Server, req.Database, req.User, req.Password)

	dbAnalyzer = dblog.NewDatabaseLogAnalyzer(dbConnection)

	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": fmt.Sprintf("已连接到 %s/%s", req.Server, req.Database),
	})
}

func handleDisconnect(c *gin.Context) {
	dbAnalyzer = nil
	dbConnection = ""
	c.JSON(http.StatusOK, gin.H{"success": true, "message": "已断开连接"})
}

func handleAnalyze(c *gin.Context) {
	if dbAnalyzer == nil {
		c.JSON(http.StatusBadRequest, gin.H{"success": false, "error": "请先连接数据库"})
		return
	}

	var req struct {
		Start      string `json:"start"`
		End        string `json:"end"`
		Table      string `json:"table"`
		Operation  string `json:"operation"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"success": false, "error": err.Error()})
		return
	}

	start := req.Start
	end := req.End
	if start == "" {
		start = time.Now().Add(-1 * time.Hour).Format("2006-01-02 15:04:05")
	}
	if end == "" {
		end = time.Now().Format("2006-01-02 15:04:05")
	}

	logs, err := dbAnalyzer.ReadLog(start, end, req.Table)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": fmt.Sprintf("读取日志失败: %v", err)})
		return
	}

	opFilter := strings.ToUpper(req.Operation)
	
	logsResponse := make([]map[string]interface{}, 0, len(logs))
	for _, logEntry := range logs {
		if opFilter != "" {
			logOp := strings.ToUpper(logEntry.Operation)
			matched := false
			
			switch opFilter {
			case "INSERT":
				if strings.Contains(logOp, "INSERT") {
					matched = true
				}
			case "UPDATE":
				if strings.Contains(logOp, "MODIFY") || strings.Contains(logOp, "UPDATE") {
					matched = true
				}
			case "DELETE":
				if strings.Contains(logOp, "DELETE") {
					matched = true
				}
			}
			
			if !matched {
				continue
			}
		}
		
		logsResponse = append(logsResponse, map[string]interface{}{
			"lsn":            logEntry.LSN,
			"type":           logEntry.Type,
			"transactionId":  logEntry.TransactionID,
			"beginTime":      logEntry.BeginTime,
			"endTime":        logEntry.EndTime,
			"objectName":     logEntry.ObjectName,
			"operation":      logEntry.Operation,
			"redoSQL":        logEntry.RedoSQL,
			"undoSQL":        logEntry.UndoSQL,
			"message":        logEntry.Message,
		})
	}

	log.Printf("返回 %d 条日志记录", len(logsResponse))

	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"logs":    logsResponse,
		"count":   len(logsResponse),
	})
}

func handleGenerateRollback(c *gin.Context) {
	var req struct {
		Logs []map[string]interface{} `json:"logs" binding:"required"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"success": false, "error": err.Error()})
		return
	}

	var dbLogs []dblog.DatabaseLog
	for _, logMap := range req.Logs {
		logEntry := dblog.DatabaseLog{}

		if v, ok := logMap["lsn"].(string); ok {
			logEntry.LSN = v
		}
		if v, ok := logMap["type"].(string); ok {
			logEntry.Type = v
		}
		if v, ok := logMap["transactionId"].(string); ok {
			logEntry.TransactionID = v
		}
		if v, ok := logMap["beginTime"].(string); ok {
			logEntry.BeginTime = v
		}
		if v, ok := logMap["endTime"].(string); ok {
			logEntry.EndTime = v
		}
		if v, ok := logMap["objectName"].(string); ok {
			logEntry.ObjectName = v
		}
		if v, ok := logMap["operation"].(string); ok {
			logEntry.Operation = v
		}
		if v, ok := logMap["redoSQL"].(string); ok {
			logEntry.RedoSQL = v
		}
		if v, ok := logMap["undoSQL"].(string); ok {
			logEntry.UndoSQL = v
		}
		if v, ok := logMap["message"].(string); ok {
			logEntry.Message = v
		}

		dbLogs = append(dbLogs, logEntry)
	}

	var sqlContent strings.Builder
	sqlContent.WriteString("-- MSSQLundosql Rollback Script\n")
	sqlContent.WriteString(fmt.Sprintf("-- Generated: %s\n", time.Now().Format("2006-01-02 15:04:05")))
	sqlContent.WriteString(fmt.Sprintf("-- Records: %d\n", len(dbLogs)))
	sqlContent.WriteString("\nBEGIN TRANSACTION;\n\n")

	count := 0
	for i, logEntry := range dbLogs {
		if logEntry.UndoSQL == "" || logEntry.UndoSQL == "null" {
			continue
		}

		sqlContent.WriteString(fmt.Sprintf("-- Task %d: %s\n", i+1, logEntry.LSN))
		sqlContent.WriteString(fmt.Sprintf("-- Op: %s on %s\n", logEntry.Operation, logEntry.ObjectName))
		sqlContent.WriteString(logEntry.UndoSQL + "\n\n")
		count++
	}

	sqlContent.WriteString("COMMIT TRANSACTION;\n")
	sqlContent.WriteString("-- ROLLBACK TRANSACTION; -- Uncomment to cancel\n")

	log.Printf("生成 %d 个回滚任务", count)

	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"sql":     sqlContent.String(),
		"count":   count,
	})
}

func handleHealth(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok", "timestamp": time.Now().Format("2006-01-02 15:04:05")})
}

func serveIndex(c *gin.Context) {
	html := `<!DOCTYPE html>
<html lang="zh-CN">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>MSSQLundosql - SQL Server 数据库回滚工具 (v1.0)</title>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); min-height: 100vh; padding: 20px; }
        .container { max-width: 1400px; margin: 0 auto; background: white; border-radius: 12px; box-shadow: 0 20px 60px rgba(0,0,0,0.3); overflow: hidden; }
        header { background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); color: white; padding: 20px 30px; }
        header h1 { font-size: 24px; margin-bottom: 5px; }
        header p { opacity: 0.9; font-size: 14px; }
        .main-content { display: flex; min-height: calc(100vh - 150px); }
        .sidebar { width: 320px; background: #f8f9fa; padding: 20px; border-right: 1px solid #e9ecef; }
        .content { flex: 1; padding: 20px; overflow-y: auto; max-height: calc(100vh - 150px); }
        .section { margin-bottom: 25px; }
        .section-title { font-size: 16px; font-weight: 600; color: #495057; margin-bottom: 15px; padding-bottom: 8px; border-bottom: 2px solid #667eea; }
        .form-group { margin-bottom: 15px; }
        .form-group label { display: block; margin-bottom: 5px; font-weight: 500; color: #495057; font-size: 14px; }
        .form-group input, .form-group select { width: 100%; padding: 10px 12px; border: 1px solid #ced4da; border-radius: 6px; font-size: 14px; transition: border-color 0.3s; }
        .form-group input:focus, .form-group select:focus { outline: none; border-color: #667eea; }
        .btn { padding: 10px 20px; border: none; border-radius: 6px; font-size: 14px; font-weight: 500; cursor: pointer; transition: all 0.3s; width: 100%; margin-bottom: 10px; }
        .btn-primary { background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); color: white; }
        .btn-primary:hover { transform: translateY(-2px); box-shadow: 0 5px 15px rgba(102, 126, 234, 0.4); }
        .btn-success { background: linear-gradient(135deg, #11998e 0%, #38ef7d 100%); color: white; }
        .btn-success:hover { transform: translateY(-2px); box-shadow: 0 5px 15px rgba(17, 153, 142, 0.4); }
        .btn-danger { background: linear-gradient(135deg, #eb3349 0%, #f45c43 100%); color: white; }
        .btn-danger:hover { transform: translateY(-2px); box-shadow: 0 5px 15px rgba(235, 51, 73, 0.4); }
        .btn-secondary { background: #6c757d; color: white; }
        .btn-secondary:hover { background: #5a6268; }
        .btn:disabled { opacity: 0.6; cursor: not-allowed; transform: none; }
        .status-bar { padding: 12px 20px; background: #f8f9fa; border-top: 1px solid #e9ecef; display: flex; justify-content: space-between; align-items: center; font-size: 13px; }
        .status-indicator { display: inline-block; width: 10px; height: 10px; border-radius: 50%; margin-right: 8px; }
        .status-connected { background: #28a745; }
        .status-disconnected { background: #dc3545; }
        .log-table { width: 100%; border-collapse: collapse; margin-top: 15px; font-size: 13px; }
        .log-table th, .log-table td { padding: 10px 12px; text-align: left; border-bottom: 1px solid #e9ecef; }
        .log-table th { background: #f8f9fa; font-weight: 600; color: #495057; position: sticky; top: 0; }
        .log-table tr:hover { background: #f8f9fa; }
        .sql-preview { background: #1e1e1e; color: #d4d4d4; padding: 20px; border-radius: 8px; font-family: 'Courier New', monospace; font-size: 13px; white-space: pre-wrap; word-wrap: break-word; max-height: 500px; overflow-y: auto; }
        .pagination { display: flex; justify-content: center; align-items: center; gap: 10px; margin: 20px 0; }
        .pagination button { padding: 8px 16px; border: 1px solid #ced4da; background: white; border-radius: 6px; cursor: pointer; }
        .pagination button:hover:not(:disabled) { background: #667eea; color: white; border-color: #667eea; }
        .pagination button:disabled { opacity: 0.5; cursor: not-allowed; }
        .pagination span { font-size: 14px; color: #495057; }
        .alert { padding: 12px 16px; border-radius: 6px; margin-bottom: 15px; font-size: 14px; }
        .alert-success { background: #d4edda; color: #155724; border: 1px solid #c3e6cb; }
        .alert-error { background: #f8d7da; color: #721c24; border: 1px solid #f5c6cb; }
        .alert-warning { background: #fff3cd; color: #856404; border: 1px solid #ffeeba; }
        .checkbox-group { display: flex; align-items: center; margin-bottom: 15px; }
        .checkbox-group input[type="checkbox"] { width: 18px; height: 18px; margin-right: 10px; }
        .checkbox-group label { font-size: 14px; color: #495057; }
    </style>
</head>
<body>
    <div class="container">
        <header>
            <h1>🔄 MSSQLundosql v1.0</h1>
            <p>SQL Server 数据库事务日志回滚工具</p>
        </header>

        <div class="main-content">
            <div class="sidebar">
                <div class="section">
                    <div class="section-title">📡 数据库连接</div>
                    <div class="form-group"><label>服务器地址</label><input type="text" id="server" placeholder="127.0.0.1"></div>
                    <div class="form-group"><label>端口</label><input type="text" id="port" placeholder="1433"></div>
                    <div class="form-group"><label>数据库名称</label><input type="text" id="database"></div>
                    <div class="form-group"><label>用户名</label><input type="text" id="username"></div>
                    <div class="form-group"><label>密码</label><input type="password" id="password"></div>
                    <button class="btn btn-primary" id="connectBtn" onclick="connectDB()">连接数据库</button>
                    <button class="btn btn-secondary" id="disconnectBtn" onclick="disconnectDB()" style="display:none;">断开连接</button>
                </div>

                <div class="section">
                    <div class="section-title">🔍 日志分析</div>
                    <div class="form-group"><label>表名 (可选)</label><input type="text" id="tableName" placeholder="例如: Employees"></div>
                    <div class="form-group"><label>操作类型</label><select id="operationType">
                        <option value="">全部</option>
                        <option value="INSERT">INSERT (插入)</option>
                        <option value="UPDATE">UPDATE (修改)</option>
                        <option value="DELETE">DELETE (删除)</option>
                    </select></div>
                    <div class="form-group"><label>开始时间</label><input type="text" id="startTime" placeholder="YYYY-MM-DD HH:MM:SS"></div>
                    <div class="form-group"><label>结束时间</label><input type="text" id="endTime" placeholder="YYYY-MM-DD HH:MM:SS"></div>
                    <button class="btn btn-primary" id="analyzeBtn" onclick="analyzeLogs()" disabled>分析日志</button>
                </div>

                <div class="section">
                    <div class="section-title">⚡ 回滚操作</div>
                    <button class="btn btn-success" id="generateBtn" onclick="generateRollback()" disabled>生成回滚脚本</button>
                </div>
            </div>

            <div class="content">
                <div class="section">
                    <h3 style="margin-bottom: 15px;">📋 事务日志记录</h3>
                    <div id="alertContainer"></div>
                    <div style="margin-bottom: 10px; font-size: 13px; color: #6c757d;">共 <span id="totalLogs">0</span> 条记录</div>
                    <div style="overflow-x: auto;">
                        <table class="log-table" id="logTable">
                            <thead><tr><th>选择</th><th>执行时间</th><th>事务ID</th><th>操作</th><th>表名</th><th>Redo SQL</th><th>Undo SQL</th></tr></thead>
                            <tbody id="logTableBody"><tr><td colspan="7" style="text-align: center; color: #6c757d;">请先连接数据库并分析日志</td></tr></tbody>
                        </table>
                    </div>
                    <div style="margin-top: 10px;">
                        <button class="btn btn-secondary" onclick="selectAll()" style="width: auto; margin-right: 10px;">全选</button>
                        <button class="btn btn-secondary" onclick="selectNone()" style="width: auto;">取消全选</button>
                    </div>
                </div>

                <div class="section" style="margin-top: 30px;">
                    <h3 style="margin-bottom: 15px;">📝 回滚 SQL 脚本</h3>
                    <div style="display: flex; gap: 10px; margin-bottom: 15px;">
                        <button class="btn btn-secondary" onclick="copySQL()" style="width: auto;">📋 复制</button>
                        <button class="btn btn-secondary" onclick="downloadExecutableSQL()" style="width: auto; background: #11998e; color: white;">⬇️ 下载可执行脚本</button>
                        <button class="btn btn-secondary" onclick="downloadSQL()" style="width: auto;">⬇️ 下载完整脚本</button>
                    </div>
                    <div class="sql-preview" id="sqlPreview">-- 点击"生成回滚脚本"按钮生成SQL</div>
                </div>
            </div>
        </div>

        <div class="status-bar">
            <div><span class="status-indicator status-disconnected" id="connIndicator"></span><span id="connStatus">未连接</span></div>
            <div><span id="currentTime"></span></div>
        </div>
    </div>

    <script>
        let currentLogs = [];
        let generatedSQL = '';
        let isConnected = false;
        let selectedLogs = new Set();

        function updateTime() { document.getElementById('currentTime').textContent = new Date().toLocaleString('zh-CN'); }
        setInterval(updateTime, 1000); updateTime();

        function showAlert(message, type = 'success') {
            const container = document.getElementById('alertContainer');
            container.innerHTML = '<div class="alert alert-' + type + '">' + message + '</div>';
            setTimeout(() => container.innerHTML = '', 5000);
        }

        async function connectDB() {
            const server = document.getElementById('server').value;
            const port = document.getElementById('port').value;
            const database = document.getElementById('database').value;
            const username = document.getElementById('username').value;
            const password = document.getElementById('password').value;
            if (!server || !database || !username) { showAlert('请填写所有必填字段', 'error'); return; }

            const btn = document.getElementById('connectBtn');
            btn.disabled = true; btn.textContent = '连接中...';

            try {
                const response = await fetch('/api/connect', {
                    method: 'POST', headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ server, port: parseInt(port) || 1433, database, user: username, password })
                });
                const data = await response.json();
                if (data.success) {
                    isConnected = true;
                    document.getElementById('connIndicator').className = 'status-indicator status-connected';
                    document.getElementById('connStatus').textContent = '已连接: ' + server + '/' + database;
                    document.getElementById('connectBtn').style.display = 'none';
                    document.getElementById('disconnectBtn').style.display = 'block';
                    document.getElementById('analyzeBtn').disabled = false;
                    showAlert('数据库连接成功！', 'success');
                } else { showAlert('连接失败: ' + data.error, 'error'); }
            } catch (error) { showAlert('连接错误: ' + error.message, 'error'); }
            finally { btn.disabled = false; btn.textContent = '连接数据库'; }
        }

        async function disconnectDB() {
            try {
                await fetch('/api/disconnect', { method: 'POST' });
                isConnected = false;
                document.getElementById('connIndicator').className = 'status-indicator status-disconnected';
                document.getElementById('connStatus').textContent = '未连接';
                document.getElementById('connectBtn').style.display = 'block';
                document.getElementById('disconnectBtn').style.display = 'none';
                document.getElementById('analyzeBtn').disabled = true;
                document.getElementById('generateBtn').disabled = true;
                document.getElementById('executeBtn').disabled = true;
                currentLogs = [];
                selectedLogs.clear();
                renderLogs();
                showAlert('已断开连接', 'success');
            } catch (error) { showAlert('断开连接错误: ' + error.message, 'error'); }
        }

        async function analyzeLogs() {
            const tableName = document.getElementById('tableName').value;
            const operationType = document.getElementById('operationType').value;
            const startTime = document.getElementById('startTime').value;
            const endTime = document.getElementById('endTime').value;

            const btn = document.getElementById('analyzeBtn');
            btn.disabled = true; btn.textContent = '分析中...';

            try {
                const response = await fetch('/api/analyze', {
                    method: 'POST', headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ table: tableName, operation: operationType, start: startTime, end: endTime })
                });
                const data = await response.json();

                if (data.success) {
                    currentLogs = data.logs;
                    selectedLogs.clear();
                    document.getElementById('totalLogs').textContent = currentLogs.length;
                    document.getElementById('generateBtn').disabled = currentLogs.length === 0;
                    renderLogs();
                    showAlert('成功分析 ' + currentLogs.length + ' 条日志记录', 'success');
                } else { showAlert('分析失败: ' + data.error, 'error'); }
            } catch (error) { showAlert('分析错误: ' + error.message, 'error'); }
            finally { btn.disabled = false; btn.textContent = '分析日志'; }
        }

        function renderLogs() {
            const tbody = document.getElementById('logTableBody');
            if (currentLogs.length === 0) {
                tbody.innerHTML = '<tr><td colspan="7" style="text-align: center; color: #6c757d;">没有日志记录</td></tr>';
                return;
            }

            tbody.innerHTML = currentLogs.map((log, idx) => {
                const isSelected = selectedLogs.has(idx);
                const executeTime = log.endTime || log.beginTime || '-';
                return '<tr>' +
                    '<td><input type="checkbox" ' + (isSelected ? 'checked' : '') + ' onchange="toggleSelect(' + idx + ')"></td>' +
                    '<td style="white-space: nowrap; font-weight: 500; color: #495057;">' + executeTime + '</td>' +
                    '<td>' + (log.transactionId || '-') + '</td>' +
                    '<td style="white-space: nowrap;"><span style="padding: 2px 6px; border-radius: 3px; font-size: 11px; font-weight: 600;">' + (log.operation || '-') + '</span></td>' +
                    '<td>' + (log.objectName || '-') + '</td>' +
                    '<td style="max-width: 200px; overflow: hidden; text-overflow: ellipsis;" title="' + (log.redoSQL || '-') + '">' + (log.redoSQL || '-') + '</td>' +
                    '<td style="max-width: 200px; overflow: hidden; text-overflow: ellipsis;" title="' + (log.undoSQL || '-') + '">' + (log.undoSQL || '-') + '</td>' +
                    '</tr>';
            }).join('');
        }

        function toggleSelect(idx) {
            if (selectedLogs.has(idx)) {
                selectedLogs.delete(idx);
            } else {
                selectedLogs.add(idx);
            }
        }

        function selectAll() {
            for (let i = 0; i < currentLogs.length; i++) {
                selectedLogs.add(i);
            }
            renderLogs();
        }

        function selectNone() {
            selectedLogs.clear();
            renderLogs();
        }

        async function generateRollback() {
            const btn = document.getElementById('generateBtn');
            if (btn.disabled) { showAlert('按钮不可用，请先分析日志并选择记录', 'warning'); return; }
            if (selectedLogs.size === 0) { showAlert('请至少选择一条日志记录', 'warning'); return; }

            const selected = [];
            for (const idx of selectedLogs) {
                selected.push(currentLogs[idx]);
            }

            btn.disabled = true; btn.textContent = '生成中...';

            try {
                const response = await fetch('/api/generate-rollback', {
                    method: 'POST', headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ logs: selected })
                });
                const data = await response.json();

                if (data.success) {
                    generatedSQL = data.sql;
                    document.getElementById('sqlPreview').textContent = generatedSQL;
                    showAlert('成功生成 ' + data.count + ' 个回滚任务', 'success');
                } else { showAlert('生成失败: ' + data.error, 'error'); }
            } catch (error) { showAlert('生成错误: ' + error.message, 'error'); }
            finally { btn.disabled = false; btn.textContent = '生成回滚脚本'; }
        }

        function copySQL() { if (generatedSQL) { navigator.clipboard.writeText(generatedSQL); showAlert('SQL已复制到剪贴板', 'success'); } }
        
        function downloadExecutableSQL() {
            if (!generatedSQL) {
                showAlert('请先生成回滚脚本', 'warning');
                return;
            }
            
            const now = new Date();
            const filename = 'rollback_' + now.toISOString().slice(0,10) + '_' + now.getTime() + '.sql';
            
            const executableSQL = generatedSQL.replace(
                /BEGIN TRANSACTION;\s*\n\n/g,
                'BEGIN TRY\n    BEGIN TRANSACTION;\n\n'
            ).replace(
                /\nCOMMIT TRANSACTION;\s*\n-- ROLLBACK TRANSACTION; -- Uncomment to cancel\s*$/,
                '\n    COMMIT TRANSACTION;\nEND TRY\nBEGIN CATCH\n    ROLLBACK TRANSACTION;\n    DECLARE @ErrorMessage NVARCHAR(4000);\n    DECLARE @ErrorSeverity INT;\n    DECLARE @ErrorState INT;\n    SELECT @ErrorMessage = ERROR_MESSAGE(), @ErrorSeverity = ERROR_SEVERITY(), @ErrorState = ERROR_STATE();\n    RAISERROR(@ErrorMessage, @ErrorSeverity, @ErrorState);\nEND CATCH;'
            );
            
            const blob = new Blob([executableSQL], { type: 'text/plain;charset=utf-8' });
            const url = URL.createObjectURL(blob);
            const a = document.createElement('a');
            a.href = url;
            a.download = filename;
            document.body.appendChild(a);
            a.click();
            document.body.removeChild(a);
            URL.revokeObjectURL(url);
            
            showAlert('可执行脚本已下载！文件名：' + filename, 'success');
        }
        
        function downloadSQL() { 
            if (!generatedSQL) {
                showAlert('请先生成回滚脚本', 'warning');
                return;
            }
            const now = new Date();
            const filename = 'rollback_full_' + now.toISOString().slice(0,10) + '_' + now.getTime() + '.sql';
            const blob = new Blob([generatedSQL], { type: 'text/plain;charset=utf-8' }); 
            const url = URL.createObjectURL(blob); 
            const a = document.createElement('a'); 
            a.href = url; 
            a.download = filename; 
            document.body.appendChild(a);
            a.click();
            document.body.removeChild(a);
            URL.revokeObjectURL(url); 
            showAlert('完整脚本已下载！文件名：' + filename, 'success');
        }
    </script>
</body>
</html>`
	c.Header("Content-Type", "text/html; charset=utf-8")
	c.String(http.StatusOK, html)
}
