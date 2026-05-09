package main

import (
	"flag"
	"fmt"
	"log"

	"MSSQLundosql/dblog"
)

func main() {
	server := flag.String("server", "127.0.0.1", "SQL Server 地址")
	port := flag.Int("port", 1433, "SQL Server 端口")
	database := flag.String("database", "", "数据库名称")
	user := flag.String("user", "sa", "用户名")
	password := flag.String("password", "", "密码")
	table := flag.String("table", "", "表名（可选）")
	startTime := flag.String("start", "", "开始时间")
	endTime := flag.String("end", "", "结束时间")

	flag.Parse()

	if *database == "" || *password == "" {
		fmt.Println("Usage: MSSQLundosql -server <server> -database <db> -user <user> -password <pwd> [-table <table>] [-start <time>] [-end <time>]")
		return
	}

	connStr := fmt.Sprintf("server=%s;port=%d;database=%s;user id=%s;password=%s",
		*server, *port, *database, *user, *password)

	analyzer := dblog.NewDatabaseLogAnalyzer(connStr)

	logs, err := analyzer.ReadLog(*startTime, *endTime, *table)
	if err != nil {
		log.Fatalf("读取日志失败: %v", err)
	}

	fmt.Printf("找到 %d 条日志记录\n\n", len(logs))

	for i, logEntry := range logs {
		fmt.Printf("=== 记录 %d ===\n", i+1)
		fmt.Printf("LSN: %s\n", logEntry.LSN)
		fmt.Printf("类型: %s\n", logEntry.Type)
		fmt.Printf("操作: %s\n", logEntry.Operation)
		fmt.Printf("表名: %s\n", logEntry.ObjectName)
		fmt.Printf("事务ID: %s\n", logEntry.TransactionID)
		fmt.Printf("开始时间: %s\n", logEntry.BeginTime)
		fmt.Printf("结束时间: %s\n", logEntry.EndTime)
		if logEntry.RedoSQL != "" {
			fmt.Printf("Redo SQL:\n%s\n", logEntry.RedoSQL)
		}
		if logEntry.UndoSQL != "" {
			fmt.Printf("Undo SQL:\n%s\n", logEntry.UndoSQL)
		}
		if logEntry.Message != "" {
			fmt.Printf("消息: %s\n", logEntry.Message)
		}
		fmt.Println()
	}
}