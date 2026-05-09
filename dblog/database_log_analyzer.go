package dblog

import (
	"context"
	"os"
	"strings"
)

type DatabaseLogAnalyzer struct {
	DB          *DatabaseOperation
	ReadPercent int
	LogFile     string
}

func NewDatabaseLogAnalyzer(connectString string) *DatabaseLogAnalyzer {
	return &DatabaseLogAnalyzer{
		DB:      NewDatabaseOperation(connectString),
		LogFile: "AnalysisLog.txt",
	}
}

func (a *DatabaseLogAnalyzer) ReadLog(startTime, endTime, objectName string) ([]DatabaseLog, error) {
	ctx := context.Background()

	if a.LogFile != "" {
		_ = os.Remove(a.LogFile)
	}

	obj := strings.TrimSpace(objectName)
	if obj != "" && !strings.Contains(obj, ".") {
		obj = "dbo." + obj
	}

	a.ReadPercent = 0
	logs, err := a.readLogDML(ctx, startTime, endTime, obj)
	if err != nil {
		return nil, err
	}

	a.ReadPercent = 100
	return logs, nil
}

type rawLog struct {
	CurrentLSN    string
	TransactionID string
	BeginTime     string
	EndTime       string
	AllocUnitName string
	Operation     string
}

// readLogDML implementation moved to dml.go for continued porting work.
