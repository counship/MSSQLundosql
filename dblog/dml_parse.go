package dblog

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"math/big"
	"sort"
	"strings"
	"time"
	"unicode/utf16"

	"golang.org/x/text/encoding/charmap"
	"golang.org/x/text/transform"
)

type mrEntry struct {
	PageID     string
	SlotID     string
	AllocUnit  string
	MR1        []byte
	MR1Text    string
}

// AnalyzeLog implements the original C# DML reconstruction logic.
func (d *DBLOGDML) AnalyzeLog(ctx context.Context, startLSN, endLSN string) ([]DatabaseLog, error) {
	logs := make([]DatabaseLog, 0)

	columnList := make([]string, 0)
	for _, col := range d.TableColumns {
		if col.DataType == SqlDbTypeTimestamp || col.IsComputed {
			continue
		}
		columnList = append(columnList, fmt.Sprintf("[%s]", col.ColumnName))
	}
	sColumnList := strings.Join(columnList, ",")

	// temp tables (session scoped)
	session := d.session
	ownedSession := false
	// If we didn't get a shared session from readLogDML, create one.
	if session == nil {
		var err error
		session, err = d.DB.OpenSession(ctx)
		if err != nil {
			return nil, err
		}
		ownedSession = true
		d.session = session
	}
	// If we don't own the session, we still must not re-create temp tables here;
	// they are already created in readLogDML's session and would be lost.
	if ownedSession {
		// Only create temp tables when we own the session.
		if err := session.ExecContext(ctx, "if object_id('tempdb..#temppagedata') is not null drop table #temppagedata; create table #temppagedata(LSN nvarchar(1000),ParentObject sysname,Object sysname,Field sysname,Value nvarchar(max));"); err != nil {
			return nil, err
		}
		if err := session.ExecContext(ctx, "create index ix_#temppagedata on #temppagedata(LSN);"); err != nil {
			return nil, err
		}
		if err := session.ExecContext(ctx, "if object_id('tempdb..#temppagedatalob') is not null drop table #temppagedatalob; create table #temppagedatalob(ParentObject sysname,Object sysname,Field sysname,Value nvarchar(max));"); err != nil {
			return nil, err
		}
		if err := session.ExecContext(ctx, "if object_id('tempdb..#ModifiedRawData') is not null drop table #ModifiedRawData; create table #ModifiedRawData([SlotID] int,[RowLog Contents 0_var] nvarchar(max),[RowLog Contents 0] varbinary(max));"); err != nil {
			return nil, err
		}

		defer session.Close()
	}

	mrList := make([]mrEntry, 0)

	sort.Slice(d.DTLogs, func(i, j int) bool { return d.DTLogs[i].CurrentLSN > d.DTLogs[j].CurrentLSN })

	for _, log := range d.DTLogs {
		if log.AllocUnitName != d.SchemaName+"."+d.TableName && !strings.HasPrefix(log.AllocUnitName, d.SchemaName+"."+d.TableName+".") {
			continue
		}
		if log.Context == "LCX_TEXT_TREE" || log.Context == "LCX_TEXT_MIX" {
			continue
		}

		// BeginTime/EndTime can be derived from sys.fn_dblog; avoid temp table dependency here.
		beginTime, endTime, err := d.queryTransactionTimeDirect(ctx, session, log.TransactionID)
		if err != nil {
			return nil, err
		}

		var mr1 []byte
		var primaryKeyValue string

		if log.Operation == "LOP_MODIFY_ROW" || log.Operation == "LOP_MODIFY_COLUMNS" {
			found := false
			var prev mrEntry
			for _, e := range mrList {
				if e.PageID == log.PageID && e.SlotID == intPtrToString(log.SlotID) && e.AllocUnit == int64PtrToString(log.AllocUnitId) {
					prev = e
					if log.Operation == "LOP_MODIFY_COLUMNS" || strings.Contains(e.MR1Text, bytesToHexString(log.RowLogContents1)) {
						found = true
					}
					break
				}
			}

			if !found && log.Operation == "LOP_MODIFY_ROW" {
				temp := bytesToHexString(log.RowLogContents2)
				if len(temp) >= 2 {
					switch temp[:2] {
					case "16":
						primaryKeyValue = temp[2 : len(temp)-8]
					case "36":
						primaryKeyValue = temp[16:]
					default:
						primaryKeyValue = ""
					}
				}

				for _, e := range mrList {
					if e.PageID == log.PageID && strings.Contains(e.MR1Text, bytesToHexString(log.RowLogContents1)) && strings.Contains(e.MR1Text, primaryKeyValue) {
						prev = e
						found = true
						break
					}
				}
			}

			if !found {
				mr1, err = d.GetMR1(ctx, session, log.Operation, log.PageID, int64PtrToString(log.AllocUnitId), log.CurrentLSN, startLSN, endLSN, bytesToHexString(log.RowLogContents0), bytesToHexString(log.RowLogContents1), primaryKeyValue)
				if err != nil {
					return nil, err
				}
				if mr1 != nil {
					// remove existing
					newList := make([]mrEntry, 0, len(mrList))
					for _, e := range mrList {
						if !(e.PageID == log.PageID && e.SlotID == intPtrToString(log.SlotID) && e.AllocUnit == int64PtrToString(log.AllocUnitId)) {
							newList = append(newList, e)
						}
					}
					mrList = newList
					mrList = append(mrList, mrEntry{PageID: log.PageID, SlotID: intPtrToString(log.SlotID), AllocUnit: int64PtrToString(log.AllocUnitId), MR1: mr1, MR1Text: bytesToHexString(mr1)})
				}
			} else {
				mr1 = prev.MR1
			}
		}

		redoSQL := ""
		undoSQL := ""
		valueList1 := ""
		valueList0 := ""
		whereList1 := ""
		whereList0 := ""
		var mr0 []byte

		switch log.Operation {
		case "LOP_INSERT_ROWS", "LOP_DELETE_ROWS":
			minLen := 2 + fixedColumnLen(d.TableColumns) + 2
			if len(log.RowLogContents0) >= minLen {
				d.TranslateData(log.RowLogContents0, d.TableColumns)
				mr0 = log.RowLogContents0
			} else {
				mr0, err = d.GetMR1(ctx, session, log.Operation, log.PageID, int64PtrToString(log.AllocUnitId), log.CurrentLSN, startLSN, endLSN, bytesToHexString(log.RowLogContents0), bytesToHexString(log.RowLogContents1), "")
				if err != nil {
					return nil, err
				}
				if len(mr0) < minLen {
					continue
				}
				d.TranslateData(mr0, d.TableColumns)
			}

			for _, col := range d.TableColumns {
				if col.DataType == SqlDbTypeTimestamp || col.IsComputed {
					continue
				}
				val := d.ColumnValue2SQLValue(col)
				if valueList1 != "" {
					valueList1 += ","
				}
				valueList1 += val

				if len(d.TableInfos.PrimaryKeyColumns) == 0 || stringSliceContains(d.TableInfos.PrimaryKeyColumns, col.ColumnName) {
					if whereList0 != "" {
						whereList0 += " and "
					}
					whereList0 += d.ColumnName2SQLName(col)
					if col.IsNull {
						whereList0 += " is "
					} else {
						whereList0 += "="
					}
					whereList0 += val
				}
			}

			if log.Operation == "LOP_INSERT_ROWS" {
				redoSQL = fmt.Sprintf("insert into [%s].[%s](%s) values(%s); ", d.SchemaName, d.TableName, sColumnList, valueList1)
				undoSQL = fmt.Sprintf("delete top(1) from [%s].[%s] where %s; ", d.SchemaName, d.TableName, whereList0)
				if d.TableInfos.IdentityColumn != "" {
					redoSQL = fmt.Sprintf("set identity_insert [%s].[%s] on; \r\n%s\r\nset identity_insert [%s].[%s] off; \r\n", d.SchemaName, d.TableName, redoSQL, d.SchemaName, d.TableName)
				}
			}
			if log.Operation == "LOP_DELETE_ROWS" {
				redoSQL = fmt.Sprintf("delete top(1) from [%s].[%s] where %s; ", d.SchemaName, d.TableName, whereList0)
				undoSQL = fmt.Sprintf("insert into [%s].[%s](%s) values(%s); ", d.SchemaName, d.TableName, sColumnList, valueList1)
				if d.TableInfos.IdentityColumn != "" {
					undoSQL = fmt.Sprintf("set identity_insert [%s].[%s] on; \r\n%s\r\nset identity_insert [%s].[%s] off; \r\n", d.SchemaName, d.TableName, undoSQL, d.SchemaName, d.TableName)
				}
			}
		case "LOP_MODIFY_ROW", "LOP_MODIFY_COLUMNS":
			if mr1 != nil {
				valueList1, valueList0, whereList1, whereList0, mr0, err = d.AnalyzeUpdate(ctx, session, log.TransactionID, mr1, log.RowLogContents0, log.RowLogContents1, log.RowLogContents3, log.RowLogContents4, log.LogRecord, d.TableColumns, log.Operation, log.CurrentLSN, log.OffsetInRow, log.ModifySize)
				if err != nil {
					return nil, err
				}
				if valueList1 != "" {
					redoSQL = fmt.Sprintf("update top(1) [%s].[%s] set %s where %s; ", d.SchemaName, d.TableName, valueList1, whereList1)
					undoSQL = fmt.Sprintf("update top(1) [%s].[%s] set %s where %s; ", d.SchemaName, d.TableName, valueList0, whereList0)
				}
			}
		}

		if (log.Operation == "LOP_MODIFY_ROW" || log.Operation == "LOP_MODIFY_COLUMNS" || log.Operation == "LOP_DELETE_ROWS") && len(mr0) > 0 {
			newList := make([]mrEntry, 0, len(mrList))
			for _, e := range mrList {
				if !(e.PageID == log.PageID && e.SlotID == intPtrToString(log.SlotID) && e.AllocUnit == int64PtrToString(log.AllocUnitId)) {
					newList = append(newList, e)
				}
			}
			mrList = newList
			mrList = append(mrList, mrEntry{
				PageID:    log.PageID,
				SlotID:    intPtrToString(log.SlotID),
				AllocUnit: int64PtrToString(log.AllocUnitId),
				MR1:       mr0,
				MR1Text:   bytesToHexString(mr0),
			})
		}

		logs = append(logs, DatabaseLog{
			LSN:           log.CurrentLSN,
			Type:          "DML",
			TransactionID: log.TransactionID,
			BeginTime:     beginTime,
			EndTime:       endTime,
			ObjectName:    fmt.Sprintf("[%s].[%s]", d.SchemaName, d.TableName),
			Operation:     log.Operation,
			RedoSQL:       redoSQL,
			UndoSQL:       undoSQL,
			Message:       "",
		})
	}

	return logs, nil
}

func fixedColumnLen(cols []TableColumn) int {
	l := 0
	for _, c := range cols {
		if !c.IsVarLenDataType {
			l += int(c.Length)
		}
	}
	return l
}

func (d *DBLOGDML) AnalyzeUpdate(ctx context.Context, session *DBSession, transactionID string, mr1, r0, r1, r3, r4, logRecord []byte, columns []TableColumn, operation string, currentLSN string, offsetInRow, modifySize *int16) (string, string, string, string, []byte, error) {
	mr1Str := bytesToHexString(mr1)
	r0Str := bytesToHexString(r0)
	r1Str := bytesToHexString(r1)
	r3Str := bytesToHexString(r3)
	logRecordStr := bytesToHexString(logRecord)

	columns0 := make([]TableColumn, len(columns))
	columns1 := make([]TableColumn, len(columns))
	for i, c := range columns {
		columns0[i] = newTableColumn(c.ColumnID, c.ColumnName, c.DataType, c.Length, c.Precision, c.Scale, c.LeafOffset, c.LeafNullBit, c.IsNullable, c.IsComputed)
		columns1[i] = newTableColumn(c.ColumnID, c.ColumnName, c.DataType, c.Length, c.Precision, c.Scale, c.LeafOffset, c.LeafNullBit, c.IsNullable, c.IsComputed)
	}

	d.TranslateData(mr1, columns1)
	d.RestoreLobPage(ctx, session, transactionID)

	var mr0Str string
	switch operation {
	case "LOP_MODIFY_ROW":
		mr0Str = d.RESTORE_LOP_MODIFY_ROW(mr1Str, r1Str, r0Str, offsetInRow, modifySize)
	case "LOP_MODIFY_COLUMNS":
		mr0Str = d.RESTORE_LOP_MODIFY_COLUMNS(logRecordStr, r3Str, r0, r1, mr1, mr1Str, columns0, columns1)
	default:
		mr0Str = mr1Str
	}

	mr0 := hexStringToBytes(mr0Str)
	d.TranslateData(mr0, columns0)

	valueList1 := ""
	valueList0 := ""
	whereList1 := ""
	whereList0 := ""

	for i := 0; i < len(columns); i++ {
		if columns[i].DataType == SqlDbTypeTimestamp || columns[i].IsComputed {
			continue
		}

		c0 := columns0[i]
		c1 := columns1[i]

		if (c0.IsNull == false && c1.IsNull == false && c0.Value != nil && c1.Value != nil && fmt.Sprintf("%v", c0.Value) != fmt.Sprintf("%v", c1.Value)) || (c0.IsNull && !c1.IsNull) || (!c0.IsNull && c1.IsNull) {
			if valueList0 != "" {
				valueList0 += ","
			}
			valueList0 += fmt.Sprintf("[%s]=%s", c0.ColumnName, d.ColumnValue2SQLValue(c0))

			if valueList1 != "" {
				valueList1 += ","
			}
			valueList1 += fmt.Sprintf("[%s]=%s", c1.ColumnName, d.ColumnValue2SQLValue(c1))
		}

		if len(d.TableInfos.PrimaryKeyColumns) == 0 || stringSliceContains(d.TableInfos.PrimaryKeyColumns, columns[i].ColumnName) {
			if whereList0 != "" {
				whereList0 += " and "
			}
			whereList0 += d.ColumnName2SQLName(columns[i])
			if c1.IsNull {
				whereList0 += " is "
			} else {
				whereList0 += "="
			}
			whereList0 += d.ColumnValue2SQLValue(c1)

			if whereList1 != "" {
				whereList1 += " and "
			}
			whereList1 += d.ColumnName2SQLName(columns[i])
			if c0.IsNull {
				whereList1 += " is "
			} else {
				whereList1 += "="
			}
			whereList1 += d.ColumnValue2SQLValue(c0)
		}
	}

	return valueList1, valueList0, whereList1, whereList0, mr0, nil
}

func (d *DBLOGDML) RestoreLobPage(ctx context.Context, session *DBSession, transactionID string) {
	for _, log := range d.DTLogs {
		if log.TransactionID != transactionID {
			continue
		}
		if log.Context != "LCX_TEXT_TREE" && log.Context != "LCX_TEXT_MIX" {
			continue
		}
		pageInfo := d.GetPageInfo(ctx, session, log.PageID)
		stemp := pageInfo.PageData

		if log.Operation == "LOP_INSERT_ROWS" {
			stemp = stuff(stemp, pageInfo.SlotBeginIndex[intPtrDefault(log.SlotID)]*2+int(int16PtrDefault(log.OffsetInRow)), len(log.RowLogContents0)*2, bytesToHexString(log.RowLogContents0))
		}
		if log.Operation == "LOP_MODIFY_ROW" {
			if len(pageInfo.SlotBeginIndex)-1 >= intPtrDefault(log.SlotID) {
				stemp = stuff(stemp, pageInfo.SlotBeginIndex[intPtrDefault(log.SlotID)]*2+int(int16PtrDefault(log.OffsetInRow)), len(log.RowLogContents1)*2, bytesToHexString(log.RowLogContents0))
			}
		}

		page := d.LobPageData[log.PageID]
		page.PageData = stemp
		d.LobPageData[log.PageID] = page
	}
}

func (d *DBLOGDML) RESTORE_LOP_MODIFY_ROW(mr1Str, r1Str, r0Str string, offsetInRow, modifySize *int16) string {
	if len(mr1Str) >= 8 {
		return stuff(mr1Str, int(int16PtrDefault(offsetInRow))*2, len(r1Str), r0Str)
	}
	return mr1Str
}

func (d *DBLOGDML) RESTORE_LOP_MODIFY_COLUMNS(logRecord, r3Str string, r0, r1, mr1 []byte, mr1Str string, columns0, columns1 []TableColumn) string {
	rowLogData := ""
	idx := strings.Index(logRecord, r3Str)
	if idx >= 0 {
		rowLogData = logRecord[idx+len(r3Str):]
	}
	if (len(logRecord)-len(rowLogData))%8 != 0 {
		rowLogData = rowLogData[(len(logRecord)-len(rowLogData))%8:]
	}

	mr0Str := mr1Str
	bfinish := false

	substr := func(s string, start int, length int) (string, bool) {
		if start < 0 || length < 0 {
			return "", false
		}
		if start > len(s) {
			return "", false
		}
		end := start + length
		if end > len(s) {
			return "", false
		}
		return s[start:end], true
	}

	align4 := func(v int) int {
		if v%4 == 0 {
			return v
		}
		return v + (4 - (v % 4))
	}

	tryBuild := func() bool {
		mr0Str = mr1Str
		j := 0
		for i := 1; i <= (len(r0) / 4); i++ {
			fstart0 := int(r0[i*4-3])<<8 + int(r0[i*4-4])
			fstart1 := int(r0[i*4-1])<<8 + int(r0[i*4-2])

			_ = fstart1
			flength0 := int(r1[i*2-1])<<8 + int(r1[i*2-2])
			flength0f4 := align4(flength0)

			fvalue0, ok := substr(rowLogData, j*2, flength0*2)
			if !ok {
				return false
			}
			j += flength0f4

			flength1 := flength0
			flength1f4 := align4(flength1)

			_, ok = substr(rowLogData, j*2, flength1*2)
			if !ok {
				return false
			}
			j += flength1f4

			if i == (len(r0)/4) && (j*2) < (len(rowLogData)-1) {
				flength1 = len(rowLogData)/2 - j
				flength1f4 = align4(flength1)
				_, ok = substr(rowLogData, j*2, flength1*2)
				if !ok {
					return false
				}
				j += flength1f4
			}

			mr0Str = stuff(mr0Str, fstart0*2, flength1*2, fvalue0)
		}

		mr0 := hexStringToBytes(mr0Str)
		d.TranslateData(mr0, columns0)
		return true
	}

	if tryBuild() {
		bfinish = true
	}

	if !bfinish {
		if len(mr1) < 4 {
			return mr1Str
		}
		max := int(math.Pow(2, float64(len(r0)/4))) - 1
		for i := 0; i <= max; i++ {
			pattern := fmt.Sprintf("%0*b", len(r0)/4, i)
			mr0Str = mr1Str
			j := 0
			fail := false
			for seg := 1; seg <= (len(r0) / 4); seg++ {
				fstart0 := int(r0[seg*4-3])<<8 + int(r0[seg*4-4])
				fstart1 := int(r0[seg*4-1])<<8 + int(r0[seg*4-2])

				flength0 := int(r1[seg*2-1])<<8 + int(r1[seg*2-2])
				flength0f4 := align4(flength0)

				fvalue0, ok := substr(rowLogData, j*2, flength0*2)
				if !ok {
					fail = true
					break
				}
				j += flength0f4

				k := int(mr1[3])<<8 + int(mr1[2])
				flength1 := 0
				if (fstart1+1) >= 5 && (fstart1+1) <= k && (fstart1+flength0+1) >= 5 && (fstart1+flength0+1) <= k {
					flength1 = flength0
				} else {
					m := 999999999
					if fstart1 == k+2 {
						var tmpcol *TableColumn
						for idx := range columns1 {
							if columns1[idx].IsVarLenDataType {
								if tmpcol == nil || columns1[idx].ColumnID < tmpcol.ColumnID {
									tmpcol = &columns1[idx]
								}
							}
						}
						if tmpcol != nil {
							m = tmpcol.LogContentsEndIndex - len(tmpcol.LogContents)/2
						}
					}

					if (j * 2) <= (len(rowLogData) - 2) {
						flength1 = 0
						for kk, n := j, fstart1; ; {
							left, ok1 := substr(rowLogData, kk*2, 2)
							right, ok2 := substr(mr1Str, n*2, 2)
							if !ok1 || !ok2 || n > m-1 || left != right {
								break
							}
							flength1++
							kk++
							n++
							if (kk*2) > (len(rowLogData)-2) || (n*2) > (len(mr1Str)-2) {
								break
							}
						}
						if pattern[seg-1] == '1' {
							flength1--
						}
						if flength1 < 0 {
							flength1 = 0
						}
					}
				}

				flength1f4 := align4(flength1)
				_, ok = substr(rowLogData, j*2, flength1*2)
				if !ok {
					fail = true
					break
				}
				j += flength1f4

				mr0Str = stuff(mr0Str, fstart0*2, flength1*2, fvalue0)
			}
			if fail {
				continue
			}
			mr0 := hexStringToBytes(mr0Str)
			d.TranslateData(mr0, columns0)
			if mr0Str != "" {
				bfinish = true
				break
			}
		}
	}

	if !bfinish || mr0Str == "" {
		mr0Str = mr1Str
	}

	return mr0Str
}

func (d *DBLOGDML) TranslateData(data []byte, columns []TableColumn) {
	if data == nil || len(data) <= 4 {
		return
	}

	index := 4
	sData := bytesToHexString(data)
	sAllColumnCount := int16(len(columns))

	sBitColumnCount := int16(0)
	for _, c := range columns {
		if c.DataType == SqlDbTypeBit {
			sBitColumnCount++
		}
	}
	sBitColumnDataLength := int16(math.Ceil(float64(sBitColumnCount) / 8.0))
	bitColumnData := make([]byte, sBitColumnDataLength)
	bitColumnDataIndex := int16(-1)
	bitValueStartIndex := 0

	uniqueCount := int16(0)
	for _, c := range columns {
		if c.DataType == SqlDbTypeUniqueIdentifier {
			uniqueCount++
		}
	}

	if uniqueCount >= 2 && !d.TableInfos.IsHeapTable {
		columns2 := make([]TableColumn, len(columns))
		j := 0
		for i := len(columns) - 1; i >= 0; i-- {
			if columns[i].DataType == SqlDbTypeUniqueIdentifier {
				columns2[j] = columns[i]
				j++
			}
		}
		for i := 0; i < len(columns); i++ {
			if columns[i].DataType != SqlDbTypeUniqueIdentifier {
				columns2[j] = columns[i]
				j++
			}
		}
		columns = columns2
	}

	index2 := int(binary.LittleEndian.Uint16(data[2:4]))
	sAllColumnCountLog := int16(binary.LittleEndian.Uint16(data[index2 : index2+2]))
	index2 += 2

	if d.TableInfos.IsHeapTable == false && !stringSliceEqual(d.TableInfos.PrimaryKeyColumns, d.TableInfos.ClusteredIndexColumns) {
		// skip rowid bit
		// handled by null status manipulation below
	}

	var columns2 []TableColumn
	if sAllColumnCount == sAllColumnCountLog {
		columns2 = columns
	} else {
		maxID := int16(0)
		for _, c := range columns {
			if c.ColumnID > maxID {
				maxID = c.ColumnID
			}
		}
		columns2 = make([]TableColumn, maxID)
		for i := int16(0); i < maxID; i++ {
			var tmp *TableColumn
			for idx := range columns {
				if columns[idx].ColumnID == i+1 {
					tmp = &columns[idx]
					break
				}
			}
			if tmp == nil {
				columns2[i] = newTableColumn(i+1, "", SqlDbTypeInt, 4, 0, 0, 0, 0, true, false)
			} else {
				columns2[i] = *tmp
			}
		}
	}

	// remove computed
	filtered := make([]TableColumn, 0)
	for _, c := range columns2 {
		if !c.IsComputed {
			filtered = append(filtered, c)
		}
	}
	columns2 = filtered

	columns3 := columns2

	if len(d.TableInfos.ClusteredIndexColumns) > 0 {
		temp := make([]TableColumn, len(columns2))
		i := 0
		for _, cc := range d.TableInfos.ClusteredIndexColumns {
			for _, c := range columns2 {
				if c.ColumnName == cc && !c.IsVarLenDataType {
					temp[i] = c
					i++
				}
			}
		}
		for _, c := range columns2 {
			found := false
			for _, t := range temp {
				if t.ColumnID == c.ColumnID && t.ColumnID != 0 {
					found = true
					break
				}
			}
			if !found {
				temp[i] = c
				i++
			}
		}
		columns3 = temp
	}

	if len(d.TableInfos.ClusteredIndexColumns) == 0 && len(d.TableInfos.PrimaryKeyColumns) > 0 {
		temp := make([]TableColumn, len(columns2))
		i := 0
		for _, cc := range d.TableInfos.PrimaryKeyColumns {
			for _, c := range columns2 {
				if c.ColumnName == cc && !c.IsVarLenDataType {
					temp[i] = c
					i++
				}
			}
		}
		for _, c := range columns2 {
			found := false
			for _, t := range temp {
				if t.ColumnID == c.ColumnID && t.ColumnID != 0 {
					found = true
					break
				}
			}
			if !found {
				temp[i] = c
				i++
			}
		}
		columns3 = temp
	}

	sNullStatusLength := int16(math.Ceil(float64(sAllColumnCountLog) / 8.0))
	sNullStatus := ""
	for i := int16(0); i < sNullStatusLength; i++ {
		sNullStatus = byteToBinaryString(data[index2]) + sNullStatus
		index2++
	}
	sNullStatus = reverseString(sNullStatus)

	if !d.TableInfos.IsHeapTable && !stringSliceEqual(d.TableInfos.PrimaryKeyColumns, d.TableInfos.ClusteredIndexColumns) {
		if len(sNullStatus) > 1 {
			sNullStatus = sNullStatus[1:]
		}
	}
	for len(sNullStatus) < len(columns3) {
		sNullStatus += "0"
	}

	for i := range columns3 {
		c := &columns3[i]
		if !c.IsNullable {
			c.IsNull = false
		} else {
			if c.LeafNullBit-1 >= 0 && int(c.LeafNullBit-1) < len(sNullStatus) {
				c.IsNull = sNullStatus[c.LeafNullBit-1: c.LeafNullBit] == "1"
			} else {
				c.IsNull = true
			}
		}
	}

	// fixed length
	for i := range columns3 {
		c := &columns3[i]
		if c.IsVarLenDataType || !c.IsExists {
			continue
		}
		index3 := index
		if index != int(c.LeafOffset) {
			index = int(c.LeafOffset)
		}
		c.LogContentsStartIndex = index

		if c.IsNull && c.IsNullable && c.DataType != SqlDbTypeBit {
			c.Value = "nullvalue"
			index += int(c.Length)
		} else {
			switch c.DataType {
			case SqlDbTypeChar:
				c.Value = decodeDefault(data[index : index+int(c.Length)])
				index += int(c.Length)
			case SqlDbTypeNChar:
				c.Value = decodeUnicode(data[index : index+int(c.Length)])
				index += int(c.Length)
			case SqlDbTypeDateTime:
				c.Value = translateDateTime(data, index)
				index += int(c.Length)
			case SqlDbTypeDateTime2:
				c.Value = translateDateTime2(data, index, c.Length, c.Scale)
				index += int(c.Length)
			case SqlDbTypeDateTimeOffset:
				c.Value = translateDateTimeOffset(data, index, c.Length, c.Scale)
				index += int(c.Length)
			case SqlDbTypeSmallDateTime:
				c.Value = translateSmallDateTime(data, index)
				index += int(c.Length)
			case SqlDbTypeDate:
				c.Value = translateDate(data, index)
				index += 3
			case SqlDbTypeTime:
				c.Value = translateTime(data, index, c.Length, c.Scale)
				index += int(c.Length)
			case SqlDbTypeInt:
				c.Value = int32(binary.LittleEndian.Uint32(data[index:]))
				index += int(c.Length)
			case SqlDbTypeBigInt:
				c.Value = int64(binary.LittleEndian.Uint64(data[index:]))
				index += int(c.Length)
			case SqlDbTypeSmallInt:
				c.Value = int16(binary.LittleEndian.Uint16(data[index:]))
				index += int(c.Length)
			case SqlDbTypeTinyInt:
				c.Value = int(data[index])
				index += int(c.Length)
			case SqlDbTypeDecimal:
				c.Value = translateDecimal(data, index, c.Length, c.Scale)
				index += int(c.Length)
			case SqlDbTypeReal:
				c.Value = translateReal(data, index, c.Length)
				index += int(c.Length)
			case SqlDbTypeFloat:
				c.Value = translateFloat(data, index, c.Length)
				index += int(c.Length)
			case SqlDbTypeMoney:
				c.Value = translateMoney(data, index)
				index += int(c.Length)
			case SqlDbTypeSmallMoney:
				c.Value = translateSmallMoney(data, index)
				index += int(c.Length)
			case SqlDbTypeBit:
				jump := 0
				bitValueStartIndex = ternaryInt(bitColumnDataIndex == -1, index, bitValueStartIndex)
				bValue := translateBit(data, columns, index, c.ColumnName, sBitColumnCount, bitColumnData, bitColumnDataIndex, &jump, &bitColumnData, &bitColumnDataIndex)
				if jump > 0 {
					bitValueStartIndex = index
				}
				index += jump
				c.LogContentsStartIndex = bitValueStartIndex
				c.Value = bValue
				c.LogContentsEndIndex = bitValueStartIndex
			case SqlDbTypeBinary:
				c.Value = translateBinary(data, index, c.Length)
				index += int(c.Length)
			case SqlDbTypeTimestamp:
				c.Value = "null"
				index += int(c.Length)
			case SqlDbTypeUniqueIdentifier:
				c.Value = translateUniqueIdentifier(data, index, c.Length)
				index += int(c.Length)
			}
		}

		if c.DataType != SqlDbTypeBit {
			c.LogContentsEndIndex = index - 1
		}
		if c.LogContentsStartIndex >= 0 && c.LogContentsEndIndex >= c.LogContentsStartIndex {
			c.LogContents = sData[c.LogContentsStartIndex*2 : (c.LogContentsEndIndex+1)*2]
		}
		index = index3
	}

	index = index2

	// variable length
	if index+1 <= len(data)-1 {
		sTemp := sData[(index+1)*2 : (index+1)*2+2] + sData[index*2:index*2+2]
		varColumnCount := parseHexInt(sTemp)
		var sVarColumnCount int16
		if varColumnCount <= 32767 && varColumnCount <= int(sAllColumnCountLog) {
			sVarColumnCount = int16(varColumnCount)
		} else {
			cnt := 0
			for _, c := range columns3 {
				if c.IsVarLenDataType {
					cnt++
				}
			}
			sVarColumnCount = int16(cnt)
		}

		index += 2
		var varLenColumns []FVarColumnInfo
		if index < len(data)-1 {
			if index*2+4 > len(sData) {
				index = len(data)
			} else {
				sTemp = sData[index*2 : index*2+4]
			}
			if sTemp == "" {
				index = len(data)
			}
			startIdx := int16(index) + sVarColumnCount*2
			if index+2 > len(data) {
				index = len(data)
			}
			endIdx := int16(0)
			if index+2 <= len(data) {
				endIdx = int16(binary.LittleEndian.Uint16(data[index : index+2]))
			}

			for i := int16(1); i <= sVarColumnCount; i++ {
				tvc := FVarColumnInfo{}
				tvc.FIndex = int16(i * -1)
				tvc.FEndIndexHex = sTemp
				tvc.InRow = strings.HasPrefix(hexStringToBinaryString(sTemp[2:4]), "0")
				tvc.FStartIndex = int(startIdx)
					if !tvc.InRow {
						tmp := hexStringToBinaryString(sTemp[2:4])
						tmp = stuff(tmp, 0, 1, "0") + hexStringToBinaryString(sTemp[0:2])
						endIdx = int16(parseBinaryInt(tmp))
					}
					tvc.FEndIndex = int(endIdx)
					start := tvc.FStartIndex * 2
					end := tvc.FEndIndex * 2
					if start < 0 {
						start = 0
					}
					if end < start {
						end = start
					}
					if end > len(sData) {
						end = len(sData)
					}
					if start > len(sData) {
						start = len(sData)
					}
					tvc.FLogContents = sData[start:end]
					varLenColumns = append(varLenColumns, tvc)

					if i < sVarColumnCount {
						index += 2
						if index*2+4 > len(sData) {
							break
						}
						sTemp = sData[index*2 : index*2+4]
						startIdx = endIdx
						if index+2 > len(data) {
							break
						}
						endIdx = int16(binary.LittleEndian.Uint16(data[index : index+2]))
					}
				}
			}

		for i := range columns3 {
			c := &columns3[i]
			if !c.IsVarLenDataType && c.IsExists {
				continue
			}

			var tvc *FVarColumnInfo
			for idx := range varLenColumns {
				if varLenColumns[idx].FIndex == c.LeafOffset {
					tvc = &varLenColumns[idx]
					break
				}
			}

			if tvc != nil {
				c.LogContentsStartIndex = tvc.FStartIndex
				c.LogContentsEndIndex = tvc.FEndIndex
				c.LogContentsEndIndexHex = tvc.FEndIndexHex
				c.LogContents = tvc.FLogContents
			}

			if c.IsNull || !c.IsExists || (tvc == nil && c.IsNull) {
				c.IsNull = true
				c.Value = "nullvalue"
				c.ValueHex = ""
				continue
			}

			if tvc != nil {
				switch c.DataType {
				case SqlDbTypeVarChar:
					c.ValueHex = tvc.FLogContents
					c.Value = decodeDefault(hexStringToBytes(tvc.FLogContents))
				case SqlDbTypeNVarChar:
					c.ValueHex = tvc.FLogContents
					c.Value = decodeUnicode(hexStringToBytes(tvc.FLogContents))
				case SqlDbTypeVarBinary:
					c.ValueHex, c.Value = d.translateVarBinary(d.session, data, *tvc)
				case SqlDbTypeVariant:
					c.ValueHex, c.Value, c.VariantBaseType, c.VariantLength, c.VariantScale, c.VariantCollation = d.translateVariant(d.session, data, *tvc)
				case SqlDbTypeXML:
					c.ValueHex, c.Value = d.translateXML(*tvc)
				case SqlDbTypeText:
					c.ValueHex, c.Value = d.translateText(d.session, *tvc, false, d.TableInfos.TextInRow)
					c.IsNull = (c.ValueHex == "" && c.Value == "nullvalue")
				case SqlDbTypeNText:
					c.ValueHex, c.Value = d.translateText(d.session, *tvc, true, d.TableInfos.TextInRow)
					c.IsNull = (c.ValueHex == "" && c.Value == "nullvalue")
				case SqlDbTypeImage:
					c.ValueHex, c.Value = d.translateImage(d.session, *tvc)
				}
			} else {
				if !c.IsNull && (c.DataType == SqlDbTypeVarChar || c.DataType == SqlDbTypeNVarChar) {
					c.Value = ""
					c.ValueHex = ""
				}
			}
		}
	} else {
		for i := range columns {
			if columns[i].IsVarLenDataType {
				columns[i].IsNull = true
			}
		}
	}

	for i := range columns {
		var tmp *TableColumn
		for j := range columns3 {
			if columns3[j].ColumnID == columns[i].ColumnID {
				tmp = &columns3[j]
				break
			}
		}
		if tmp != nil {
			columns[i].IsNull = tmp.IsNull
			columns[i].Value = tmp.Value
			columns[i].LogContentsStartIndex = tmp.LogContentsStartIndex
			columns[i].LogContentsEndIndex = tmp.LogContentsEndIndex
		} else {
			columns[i].IsNull = true
			columns[i].Value = "nullvalue"
			columns[i].LogContentsStartIndex = -1
			columns[i].LogContentsEndIndex = -1
		}
	}
}

func (d *DBLOGDML) GetMR1(ctx context.Context, session *DBSession, operation, pageID, allocUnitId, currentLSN, startLSN, endLSN, r0, r1, primaryKeyValue string) ([]byte, error) {
	parts := strings.Split(pageID, ":")
	if len(parts) != 2 {
		return nil, nil
	}
	fileID := parseHexInt(parts[0])
	pageNum := parseHexInt(parts[1])

	dbcc := fmt.Sprintf("DBCC PAGE('%s',%d,%d,3) with tableresults,no_infomsgs;", d.DatabaseName, fileID, pageNum)
	dbcc = strings.ReplaceAll(dbcc, "'", "''")
	insert := "set transaction isolation level read uncommitted; insert into #temppagedata(ParentObject,Object,Field,Value) exec('" + dbcc + "');"
	if err := session.ExecContext(ctx, insert); err != nil {
		return nil, err
	}
	if err := session.ExecContext(ctx, fmt.Sprintf("update #temppagedata set LSN=N'%s' where LSN is null;", currentLSN)); err != nil {
		return nil, err
	}

	var check1, check2 string
	switch operation {
	case "LOP_MODIFY_ROW":
		check1 = r1
		check2 = primaryKeyValue
	case "LOP_INSERT_ROWS":
		if len(r0) >= 8 {
			check1 = r0[8:16]
		}
	default:
		check1 = ""
		check2 = ""
	}

	if err := session.ExecContext(ctx, "truncate table #ModifiedRawData;"); err != nil {
		return nil, err
	}

	sql1 := " insert into #ModifiedRawData([RowLog Contents 0_var]) " +
		" select [RowLog Contents 0_var]=upper(replace(stuff((select replace(substring(C.[Value],charindex(N':',[Value],1)+1,48),N'†',N'') " +
		"                                                     from #temppagedata C " +
		"                                                     where C.[LSN]=N'" + currentLSN + "' " +
		"                                                     and C.[ParentObject] like 'Slot '+ltrim(rtrim(A.[Slot ID]))+' Offset%' " +
		"                                                     and C.[Object] like N'%Memory Dump%' " +
		"                                                     group by C.[Value] " +
		"                                                     for xml path('')),1,1,N''),N' ',N'')) " +
		" from #LogList A " +
		" where A.[Current LSN]='" + currentLSN + "'; "
	if err := session.ExecContext(ctx, sql1); err != nil {
		return nil, err
	}

	countSQL := "select count(1) from #ModifiedRawData where [RowLog Contents 0_var] like N'%" + safeLike(check1) + "%';"
		cnt, _ := d.queryInt(ctx, session, countSQL)
	isFound := cnt > 0

	if !isFound && operation == "LOP_MODIFY_ROW" {
		if err := session.ExecContext(ctx, "truncate table #ModifiedRawData;"); err != nil {
			return nil, err
		}

		sql2 := "with t as(" +
			"select *,SlotID=replace(substring(ParentObject,5,charindex(N'Offset',ParentObject)-5),N' ',N'') " +
			" from #temppagedata " +
			" where LSN=N'" + currentLSN + "' " +
			" and Object like N'%Memory Dump%'), " +
			"u as(" +
			"select [SlotID]=a.SlotID, " +
			"       [RowLog Contents 0_var]=upper(replace(stuff((select replace(substring(b.Value,charindex(N':',b.Value,1)+1,48),N'†',N'') " +
			"                                                    from t b " +
			"                                                    where b.SlotID=a.SlotID " +
			"                                                    group by b.Value " +
			"                                                    for xml path('')),1,1,N''),N' ',N'')) " +
			" from t a " +
			" group by a.SlotID) " +
			"insert into #ModifiedRawData([SlotID],[RowLog Contents 0_var]) " +
			"select [SlotID],[RowLog Contents 0_var] " +
			" from u " +
			" where [RowLog Contents 0_var] like N'%" + safeLike(check1) + "%' " +
			" and substring([RowLog Contents 0_var],9,len([RowLog Contents 0_var])-8) like N'%" + safeLike(check2) + "%'; "
		if err := session.ExecContext(ctx, sql2); err != nil {
			return nil, err
		}

		cnt, _ = d.queryInt(ctx, session, countSQL)
		isFound = cnt > 0
	}

	if isFound {
		if err := session.ExecContext(ctx, "update #ModifiedRawData set [RowLog Contents 0]=cast('' as xml).value('xs:hexBinary(substring(sql:column(\"[RowLog Contents 0_var]\"), 0) )', 'varbinary(max)');"); err != nil {
			return nil, err
		}

		row := session.QueryRowContext(ctx, "select top 1 [RowLog Contents 0] from #ModifiedRawData;")
		var mr1 []byte
		if err := row.Scan(&mr1); err != nil {
			return nil, err
		}
		return mr1, nil
	}

	return nil, nil
}

func (d *DBLOGDML) GetPageInfo(ctx context.Context, session *DBSession, pageID string) FPageInfo {
	if p, ok := d.LobPageData[pageID]; ok {
		return p
	}

	parts := strings.Split(pageID, ":")
	if len(parts) != 2 {
		return FPageInfo{}
	}
	fileNum := parseHexInt(parts[0])
	pageNum := parseHexInt(parts[1])

	page := FPageInfo{
		FileNum:         fileNum,
		PageNum:         int64(pageNum),
		FileNumPageNumHex: pageID,
	}

	_ = session.ExecContext(ctx, "truncate table #temppagedatalob;")
	dbcc := fmt.Sprintf("DBCC PAGE('%s',%d,%d,2) with tableresults,no_infomsgs;", d.DatabaseName, fileNum, pageNum)
	dbcc = strings.ReplaceAll(dbcc, "'", "''")
	insert := "set transaction isolation level read uncommitted; insert into #temppagedatalob(ParentObject,Object,Field,Value) exec('" + dbcc + "');"
	_ = session.ExecContext(ctx, insert)

	// PageData
	dataRows, _ := session.QueryContext(ctx, "select Value=replace(upper(substring(Value,21,44)),N' ',N'') from #temppagedatalob where ParentObject=N'DATA:' order by Value;")
	partsData := make([]string, 0)
	if dataRows != nil {
		defer dataRows.Close()
		for dataRows.Next() {
			var v sql.NullString
			_ = dataRows.Scan(&v)
			partsData = append(partsData, v.String)
		}
	}
	page.PageData = strings.Join(partsData, "")

	row := session.QueryRowContext(ctx, "select Value from #temppagedatalob where ParentObject=N'PAGE HEADER:' and Field=N'm_type';")
	var pageType sql.NullString
	_ = row.Scan(&pageType)
	page.PageType = pageType.String

	row = session.QueryRowContext(ctx, "select Value from #temppagedatalob where ParentObject=N'PAGE HEADER:' and Field=N'm_slotCnt';")
	var slotCnt sql.NullInt64
	_ = row.Scan(&slotCnt)
	page.SlotCnt = int(slotCnt.Int64)

	page.SlotBeginIndex = make([]int, page.SlotCnt)
	slotArray := strings.ReplaceAll(page.PageData, "†", "")
	if len(slotArray) >= page.SlotCnt*4 {
		slotArray = slotArray[len(slotArray)-page.SlotCnt*4:]
	}
	for i, j := 0, len(slotArray)-2; i <= page.SlotCnt-1; i, j = i+1, j-4 {
		tmp := slotArray[j:j+2] + slotArray[j-2:j]
		page.SlotBeginIndex[i] = parseHexInt(tmp)
	}

	d.LobPageData[pageID] = page
	return page
}

func (d *DBLOGDML) ColumnValue2SQLValue(col TableColumn) string {
	dataType := col.DataType
	if col.DataType == SqlDbTypeVariant && col.VariantBaseType != nil {
		dataType = *col.VariantBaseType
	}

	if col.IsNull || col.Value == nil || dataType == SqlDbTypeUnknown {
		return "null"
	}

	noSep := map[SqlDbType]bool{
		SqlDbTypeTinyInt: true, SqlDbTypeBigInt: true, SqlDbTypeSmallInt: true, SqlDbTypeInt: true,
		SqlDbTypeMoney: true, SqlDbTypeSmallMoney: true, SqlDbTypeBit: true, SqlDbTypeDecimal: true,
		SqlDbTypeFloat: true, SqlDbTypeReal: true, SqlDbTypeVarBinary: true, SqlDbTypeBinary: true,
		SqlDbTypeImage: true,
	}
	unicode := map[SqlDbType]bool{SqlDbTypeNVarChar: true, SqlDbTypeNChar: true, SqlDbTypeNText: true, SqlDbTypeXML: true}

	needSep := !noSep[dataType]
	isUnicode := unicode[dataType]

	value := fmt.Sprintf("%v", col.Value)
	value = strings.ReplaceAll(value, "'", "''")
	if needSep {
		value = "'" + value + "'"
	}
	if isUnicode {
		value = "N" + value
	}

	if col.DataType == SqlDbTypeVariant {
		switch dataType {
		case SqlDbTypeUniqueIdentifier:
			value = "cast(" + value + " as uniqueIdentifier)"
		case SqlDbTypeDate:
			value = "cast(" + value + " as date)"
		case SqlDbTypeTime:
			value = fmt.Sprintf("cast(%s as time(%d))", value, int16PtrDefault(col.VariantScale))
		case SqlDbTypeDateTime2:
			value = fmt.Sprintf("cast(%s as datetime2(%d))", value, int16PtrDefault(col.VariantScale))
		case SqlDbTypeDateTimeOffset:
			value = fmt.Sprintf("cast(%s as datetimeoffset(%d))", value, int16PtrDefault(col.VariantScale))
		case SqlDbTypeTinyInt:
			value = "cast(" + value + " as tinyint)"
		case SqlDbTypeSmallInt:
			value = "cast(" + value + " as smallint)"
		case SqlDbTypeInt:
			value = "cast(" + value + " as int)"
		case SqlDbTypeSmallDateTime:
			value = "cast(" + value + " as smalldatetime)"
		case SqlDbTypeReal:
			value = "cast(" + value + " as real)"
		case SqlDbTypeMoney:
			value = "cast(" + value + " as money)"
		case SqlDbTypeDateTime:
			value = "cast(" + value + " as datetime)"
		case SqlDbTypeFloat:
			value = fmt.Sprintf("cast(%s as float(%d))", value, int16PtrDefault(col.VariantLength))
		case SqlDbTypeBit:
			value = "cast(" + value + " as bit)"
		case SqlDbTypeDecimal:
			value = fmt.Sprintf("cast(%s as numeric(%d,%d))", value, int16PtrDefault(col.VariantLength), int16PtrDefault(col.VariantScale))
		case SqlDbTypeVarBinary:
			value = fmt.Sprintf("cast(%s as varbinary(%d))", value, int16PtrDefault(col.VariantLength))
		case SqlDbTypeBinary:
			value = fmt.Sprintf("cast(%s as binary(%d))", value, int16PtrDefault(col.VariantLength))
		case SqlDbTypeChar:
			collate := ""
			if col.VariantCollation != "" {
				collate = "collate " + col.VariantCollation + " "
			}
			value = fmt.Sprintf("cast(%s %sas char(%d))", value, collate, int16PtrDefault(col.VariantLength))
		case SqlDbTypeSmallMoney:
			value = "cast(" + value + " as smallmoney)"
		case SqlDbTypeBigInt:
			value = "cast(" + value + " as bigint)"
		case SqlDbTypeVarChar:
			collate := ""
			if col.VariantCollation != "" {
				collate = "collate " + col.VariantCollation + " "
			}
			value = fmt.Sprintf("cast(%s %sas varchar(%d))", value, collate, int16PtrDefault(col.VariantLength))
		case SqlDbTypeNVarChar:
			collate := ""
			if col.VariantCollation != "" {
				collate = "collate " + col.VariantCollation + " "
			}
			value = fmt.Sprintf("cast(%s %sas nvarchar(%d))", value, collate, int16PtrDefault(col.VariantLength))
		case SqlDbTypeNChar:
			collate := ""
			if col.VariantCollation != "" {
				collate = "collate " + col.VariantCollation + " "
			}
			value = fmt.Sprintf("cast(%s %sas nchar(%d))", value, collate, int16PtrDefault(col.VariantLength))
		}
	}

	return value
}

func (d *DBLOGDML) ColumnName2SQLName(col TableColumn) string {
	switch col.DataType {
	case SqlDbTypeText:
		return fmt.Sprintf("cast([%s] as varchar(max))", col.ColumnName)
	case SqlDbTypeNText:
		return fmt.Sprintf("cast([%s] as nvarchar(max))", col.ColumnName)
	default:
		return fmt.Sprintf("[%s]", col.ColumnName)
	}
}

func translateBit(data []byte, columns []TableColumn, currentIndex int, columnName string, bitColumnCount int16, bitData0 []byte, bitDataIndex0 int16, jump *int, bitData1 *[]byte, bitDataIndex1 *int16) string {
	*bitData1 = bitData0
	*bitDataIndex1 = bitDataIndex0

	currentBitIndex := int16(0)
	for i := 0; i < len(columns); i++ {
		if columns[i].DataType == SqlDbTypeBit {
			currentBitIndex++
			if columns[i].ColumnName == columnName {
				break
			}
		}
	}

	*jump = 0
	if *bitDataIndex1 == -1 || (*bitDataIndex1+1)*8 < currentBitIndex {
		*bitDataIndex1 = *bitDataIndex1 + 1
		copy((*bitData1)[*bitDataIndex1:*bitDataIndex1+1], data[currentIndex:currentIndex+1])
		*jump++
	}

	bitStr := ""
	for i := int(*bitDataIndex1); i >= 0; i-- {
		bitStr += byteToBinaryString((*bitData1)[i])
	}
	bitStr = reverseString(bitStr)
	return bitStr[currentBitIndex-1 : currentBitIndex]
}

func translateDate(data []byte, idx int) string {
	b := []byte{data[idx], data[idx+1], data[idx+2]}
	hex := ""
	for _, v := range b {
		hex = fmt.Sprintf("%02X", v) + hex
	}
	days := parseHexInt(hex) - 693595
	date := time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, days)
	return date.Format("2006-01-02")
}

func translateDateTime(data []byte, idx int) string {
	sec := int32(binary.LittleEndian.Uint32(data[idx:]))
	date := time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(float64(sec)*3.3333333333*float64(time.Millisecond)))
	idx += 4
	days := int32(binary.LittleEndian.Uint32(data[idx:]))
	date = date.AddDate(0, 0, int(days))
	return date.Format("2006-01-02 15:04:05.000")
}

func translateTime(data []byte, idx int, length int16, scale int16) string {
	b := make([]byte, length)
	copy(b, data[idx:idx+int(length)])
	hex := ""
	for _, v := range b {
		hex = fmt.Sprintf("%02X", v) + hex
	}
	dec := new(big.Int)
	dec.SetString(hex, 16)
	decStr := dec.String()

	var secondsStr, frac string
	if len(decStr) <= int(scale) {
		secondsStr = "0"
		frac = strings.Repeat("0", int(scale)) + decStr
		frac = frac[len(frac)-int(scale):]
	} else {
		secondsStr = decStr[:len(decStr)-int(scale)]
		frac = decStr[len(decStr)-int(scale):]
	}

	seconds := parseInt64(secondsStr)
	date := time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(seconds) * time.Second)
	result := date.Format("15:04:05")
	if len(frac) > 0 {
		result += "." + frac
	}
	return result
}

func translateDateTime2(data []byte, idx int, length int16, scale int16) string {
	b := make([]byte, length)
	copy(b, data[idx:idx+int(length)])
	timePart := translateTime(b, 0, length-3, scale)
	datePart := translateDate(b, int(length-3))
	return datePart + " " + timePart
}

func translateDateTimeOffset(data []byte, idx int, length int16, scale int16) string {
	b := make([]byte, length)
	copy(b, data[idx:idx+int(length)])

	sign := 1
	offset := int16(parseHexInt(fmt.Sprintf("%X", b[length-1])[1:]+fmt.Sprintf("%02X", b[length-2])))
	if byteToBinaryString(b[length-1])[0:1] == "1" {
		sign = -1
		offset = int16(parseHexInt("FFF") + 1 - int(offset))
	}
	date := time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(offset) * time.Minute)
	offsetStr := fmt.Sprintf("%s%s", ternaryString(sign == 1, "+", "-"), date.Format("15:04"))

	datePart := translateDate(b, int(length-5))
	timePart := translateTime(b, 0, length-5, scale)

	dt, _ := time.Parse("2006-01-02 15:04:05", strings.Split(timePart, ".")[0])
	_ = dt
	return datePart + " " + timePart + offsetStr
}

func translateSmallDateTime(data []byte, idx int) string {
	b := data[idx : idx+4]
	minutes := parseHexInt(fmt.Sprintf("%02X%02X", b[1], b[0]))
	days := parseHexInt(fmt.Sprintf("%02X%02X", b[3], b[2]))
	date := time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(minutes) * time.Minute).AddDate(0, 0, days)
	return date.Format("2006-01-02 15:04:05")
}

func translateMoney(data []byte, idx int) string {
	b := data[idx : idx+8]
	sign := ""
	if byteToBinaryString(b[7])[7:8] == "1" {
		sign = "-"
	}
	hex := ""
	for i := 7; i >= 0; i-- {
		hex += fmt.Sprintf("%02X", b[i])
	}
	val := new(big.Int)
	val.SetString(hex, 16)
	if sign != "" {
		max := new(big.Int)
		max.SetString("FFFFFFFFFFFFFFFF", 16)
		max = max.Add(max, big.NewInt(1))
		val = max.Sub(max, val)
	}
	str := val.String()
	if len(str) < 5 {
		str = strings.Repeat("0", 5-len(str)) + str
	}
	str = str[:len(str)-4] + "." + str[len(str)-4:]
	if sign == "-" && strings.HasPrefix(str, "-") {
		sign = ""
		str = str[1:]
	}
	return sign + str
}

func translateSmallMoney(data []byte, idx int) string {
	b := data[idx : idx+4]
	sign := ""
	if byteToBinaryString(b[3])[7:8] == "1" {
		sign = "-"
	}
	hex := ""
	for i := 3; i >= 0; i-- {
		hex += fmt.Sprintf("%02X", b[i])
	}
	val := new(big.Int)
	val.SetString(hex, 16)
	if sign != "" {
		max := new(big.Int)
		max.SetString("FFFFFFFF", 16)
		max = max.Add(max, big.NewInt(1))
		val = max.Sub(max, val)
	}
	str := val.String()
	if len(str) < 5 {
		str = strings.Repeat("0", 5-len(str)) + str
	}
	str = str[:len(str)-4] + "." + str[len(str)-4:]
	if sign == "-" && strings.HasPrefix(str, "-") {
		sign = ""
		str = str[1:]
	}
	return sign + str
}

func translateDecimal(data []byte, idx int, length int16, scale int16) string {
	b := make([]byte, length)
	copy(b, data[idx:idx+int(length)])
	sign := 1
	if fmt.Sprintf("%02X", b[0]) == "00" {
		sign = -1
	}
	hex := ""
	for i := 1; i < len(b); i++ {
		hex = fmt.Sprintf("%02X", b[i]) + hex
	}
	val := new(big.Int)
	val.SetString(hex, 16)
	str := val.String()
	if len(str) < int(scale)+1 {
		str = strings.Repeat("0", int(scale)+1-len(str)) + str
	}
	str = str[:len(str)-int(scale)] + "." + str[len(str)-int(scale):]
	if sign < 0 {
		str = "-" + str
	}
	return str
}

func translateReal(data []byte, idx int, length int16) string {
	b := data[idx : idx+int(length)]
	sign := 1
	if byteToBinaryString(b[3])[0:1] == "1" {
		sign = -1
	}

	expBits := byteToBinaryString(b[3])[1:8] + byteToBinaryString(b[2])[0:1]
	exp := parseBinaryInt(expBits)

	fracBits := byteToBinaryString(b[2])[1:] + byteToBinaryString(b[1]) + byteToBinaryString(b[0])
	if exp == 0 && fracBits == strings.Repeat("0", 23) {
		return "0"
	}

	frac := 1.0
	for i := 0; i < len(fracBits); i++ {
		if fracBits[i] == '1' {
			frac += math.Pow(2, -1*float64(i+1))
		}
	}
	val := float64(sign) * frac * math.Pow(2, float64(exp-127))
	return fmt.Sprintf("%v", float32(val))
}

func translateFloat(data []byte, idx int, length int16) string {
	b := data[idx : idx+int(length)]
	sign := 1
	if byteToBinaryString(b[7])[0:1] == "1" {
		sign = -1
	}

	expBits := byteToBinaryString(b[length-1])[1:8] + byteToBinaryString(b[length-2])[0:4]
	exp := parseBinaryInt(expBits)

	fracBits := byteToBinaryString(b[6])[4:] + byteToBinaryString(b[5]) + byteToBinaryString(b[4]) + byteToBinaryString(b[3]) + byteToBinaryString(b[2]) + byteToBinaryString(b[1]) + byteToBinaryString(b[0])
	if exp == 0 && fracBits == strings.Repeat("0", 52) {
		return "0"
	}

	frac := 1.0
	for i := 0; i < len(fracBits); i++ {
		if fracBits[i] == '1' {
			frac += math.Pow(2, -1*float64(i+1))
		}
	}
	val := float64(sign) * frac * math.Pow(2, float64(exp-1023))
	return fmt.Sprintf("%v", val)
}

func translateBinary(data []byte, idx int, length int16) string {
	b := data[idx : idx+int(length)]
	hex := "0x"
	for i := 0; i < len(b); i++ {
		hex += fmt.Sprintf("%02X", b[i])
	}
	return hex
}

func (d *DBLOGDML) translateVarBinary(session *DBSession, data []byte, pvc FVarColumnInfo) (string, string) {
	if pvc.InRow {
		start := pvc.FStartIndex
		length := pvc.FEndIndex - pvc.FStartIndex
		b := data[start : start+length]
		hex := bytesToHexString(b)
		return hex, "0x" + hex
	}
	if session == nil {
		return "", "0x"
	}

	pointer := pvc.FLogContents
	pointer = stuff(pointer, 0, 12*2, "")
	i := 0
	tmp := pointer[i*2 : i*2+12*2]
	first := newFPageInfo(tmp, "INROW")
	i += 12

	mix := d.GetPageInfo(context.Background(), session, first.FileNumPageNumHex)
	first.PageData = mix.PageData
	first.PageType = mix.PageType

	pages := make([]FPageInfo, 0)
	if first.PageType == "4" {
		pagedata := first.PageData
		pagedata = stuff(pagedata, 0, (96+16)*2, "")
		pageqty := parseHexInt(pagedata[2:4] + pagedata[0:2])
		for i = 0; i < pageqty; i++ {
			tmp = pagedata[8+i*16*2 : 8+i*16*2+16*2]
			textMix := newFPageInfo(tmp, "TEXT_TREE_PAGE")
			pages = append(pages, textMix)
		}
	}

	if first.PageType == "3" {
		pages = append(pages, first)
		for i+12 <= (len(pointer) / 2) {
			tmp = pointer[i*2 : i*2+12*2]
			textMix := newFPageInfo(tmp, "INROW")
			pages = append(pages, textMix)
			i += 12
		}
	}

	fvaluehex := ""
	for i, tp := range pages {
		cutlen := int(tp.Offset)
		if i > 0 {
			cutlen = int(tp.Offset - pages[i-1].Offset)
		}
		textmix := d.GetPageInfo(context.Background(), session, tp.FileNumPageNumHex)
		pagedata := textmix.PageData
		pagedata = stuff(pagedata, 0, (96+14)*2, "")
		pagedata = stuff(pagedata, len(pagedata)-42*2, 42*2, "")
		pagedata = pagedata[:cutlen*2]
		fvaluehex += pagedata
	}

	return fvaluehex, "0x" + fvaluehex
}

func translateUniqueIdentifier(data []byte, idx int, length int16) string {
	b := data[idx : idx+int(length)]
	res := ""
	for i := 0; i <= 3; i++ {
		res += fmt.Sprintf("%02X", b[3-i])
	}
	res += "-" + fmt.Sprintf("%02X%02X", b[5], b[4]) + "-" + fmt.Sprintf("%02X%02X", b[7], b[6]) + "-" + fmt.Sprintf("%02X%02X", b[8], b[9]) + "-"
	for i := 10; i < int(length); i++ {
		res += fmt.Sprintf("%02X", b[i])
	}
	return res
}

func (d *DBLOGDML) translateText(session *DBSession, pvc FVarColumnInfo, isNText bool, textInRow int) (string, string) {
	var hex string
	if !pvc.InRow {
		if session == nil {
			return "", "nullvalue"
		}
		if textInRow == 0 {
			hex = d.getLOBDataHex(session, pvc.FLogContents)
		} else {
			hex = d.getLOBDataHexForTextInRow(session, pvc.FLogContents)
		}
	} else {
		hex = pvc.FLogContents
	}
	if hex != "" {
		if !isNText {
			return hex, decodeDefault(hexStringToBytes(hex))
		}
		return hex, decodeUnicode(hexStringToBytes(hex))
	}
	return "", "nullvalue"
}

func (d *DBLOGDML) translateImage(session *DBSession, pvc FVarColumnInfo) (string, string) {
	var hex string
	if pvc.InRow {
		hex = pvc.FLogContents
	} else {
		if session == nil {
			return "", "0x"
		}
		hex = d.getLOBDataHex(session, pvc.FLogContents)
	}
	return hex, "0x" + hex
}

func (d *DBLOGDML) translateXML(pvc FVarColumnInfo) (string, string) {
	logcont := pvc.FLogContents
	logcont = stuff(logcont, 0, 10, "")
	stacks := make([]string, 0)
	f0type := ""
	lastnode := ""
	value := ""

	for i := 0; i <= len(logcont)-1; {
		switch logcont[i : i+2] {
		case "F0":
			i += 2
			nlen1 := logcont[i : i+2]
			length := parseHexInt(nlen1)
			if length >= 128 {
				i += 2
				nlen2 := logcont[i : i+2]
				length = parseHexInt(nlen2)*128 + (parseHexInt(nlen1) - 128)
			}
			i += 2
			ncont := logcont[i : i+length*4]
			nvalue := decodeUnicode(hexStringToBytes(ncont))
			i += length * 4
			i += 12
			f0type = logcont[i-4 : i-2]
			if f0type == "F8" {
				value += "<" + nvalue + ">"
				lastnode = nvalue
				stacks = append(stacks, nvalue)
			}
			if f0type == "F6" {
				if strings.HasSuffix(value, ">") {
					value = value[:len(value)-1]
				}
				value += " " + nvalue + "="
			}
		case "11":
			i += 2
			nlen1 := logcont[i : i+2]
			length := parseHexInt(nlen1)
			if length >= 128 {
				i += 2
				nlen2 := logcont[i : i+2]
				length = parseHexInt(nlen2)*128 + (parseHexInt(nlen1) - 128)
			}
			i += 2
			ncont := logcont[i : i+length*4]
			nvalue := decodeUnicode(hexStringToBytes(ncont))
			if f0type == "F8" {
				value += nvalue
			}
			if f0type == "F6" {
				value += "\"" + nvalue + "\""
			}
			i += length * 4
		case "F7":
			if len(stacks) > 0 {
				last := stacks[len(stacks)-1]
				value += "</" + last + ">"
				stacks = stacks[:len(stacks)-1]
			}
			i += 2
		case "F5":
			value += ">"
			f0type = "F8"
			i += 2
		case "F8":
			value += "<" + lastnode + ">"
			stacks = append(stacks, lastnode)
			i += 4
		default:
			i += 2
		}
	}

	return pvc.FLogContents, value
}

func (d *DBLOGDML) translateVariant(session *DBSession, data []byte, pvc FVarColumnInfo) (string, string, *SqlDbType, *int16, *int16, string) {
	logcont := pvc.FLogContents
	var baseType *SqlDbType
	var length *int16
	var scale *int16
	collation := ""
	fvaluehex := ""
	fvalue := ""

	switch logcont[:4] {
	case "2401":
		bt := SqlDbTypeUniqueIdentifier
		baseType = &bt
		fvaluehex = logcont[4:]
		fvalue = translateUniqueIdentifier(data, pvc.FStartIndex+2, 16)
	case "2801":
		bt := SqlDbTypeDate
		baseType = &bt
		fvaluehex = logcont[4:]
		fvalue = translateDate(data, pvc.FStartIndex+2)
	case "2901":
		bt := SqlDbTypeTime
		baseType = &bt
		fvaluehex = logcont[6:]
		l := int16(pvc.FEndIndex - pvc.FStartIndex - 3)
		v := int16(parseHexInt(logcont[4:6]))
		scale = &v
		fvalue = translateTime(data, pvc.FStartIndex+3, l, v)
	case "2A01":
		bt := SqlDbTypeDateTime2
		baseType = &bt
		fvaluehex = logcont[6:]
		l := int16(pvc.FEndIndex - pvc.FStartIndex - 3)
		v := int16(parseHexInt(logcont[4:6]))
		scale = &v
		fvalue = translateDateTime2(data, pvc.FStartIndex+3, l, v)
	case "2B01":
		bt := SqlDbTypeDateTimeOffset
		baseType = &bt
		fvaluehex = logcont[6:]
		l := int16(pvc.FEndIndex - pvc.FStartIndex - 3)
		v := int16(parseHexInt(logcont[4:6]))
		scale = &v
		fvalue = translateDateTimeOffset(data, pvc.FStartIndex+3, l, v)
	case "3001":
		bt := SqlDbTypeTinyInt
		baseType = &bt
		fvaluehex = logcont[4:]
		fvalue = fmt.Sprintf("%d", parseHexInt(fvaluehex))
	case "3401":
		bt := SqlDbTypeSmallInt
		baseType = &bt
		fvaluehex = logcont[4:]
		tmp := fvaluehex[2:4] + fvaluehex[0:2]
		fvalue = fmt.Sprintf("%d", parseHexInt(tmp))
	case "3801":
		bt := SqlDbTypeInt
		baseType = &bt
		fvaluehex = logcont[4:]
		tmp := fvaluehex[6:8] + fvaluehex[4:6] + fvaluehex[2:4] + fvaluehex[0:2]
		fvalue = fmt.Sprintf("%d", parseHexInt(tmp))
	case "3A01":
		bt := SqlDbTypeSmallDateTime
		baseType = &bt
		fvaluehex = logcont[4:]
		fvalue = translateSmallDateTime(data, pvc.FStartIndex+2)
	case "3B01":
		bt := SqlDbTypeReal
		baseType = &bt
		fvaluehex = logcont[4:]
		l := int16(len(fvaluehex) / 2)
		length = &l
		fvalue = translateReal(data, pvc.FStartIndex+2, l)
	case "3C01":
		bt := SqlDbTypeMoney
		baseType = &bt
		fvaluehex = logcont[4:]
		fvalue = translateMoney(data, pvc.FStartIndex+2)
	case "3D01":
		bt := SqlDbTypeDateTime
		baseType = &bt
		fvaluehex = logcont[4:]
		fvalue = translateDateTime(data, pvc.FStartIndex+2)
	case "3E01":
		bt := SqlDbTypeFloat
		baseType = &bt
		fvaluehex = logcont[4:]
		l := int16(len(fvaluehex) / 2)
		length = int16PtrFromInt(ternaryInt(l == 8, 53, 24))
		fvalue = translateFloat(data, pvc.FStartIndex+2, l)
	case "6801":
		bt := SqlDbTypeBit
		baseType = &bt
		fvaluehex = logcont[4:]
		if fvaluehex == "01" {
			fvalue = "1"
		} else {
			fvalue = "0"
		}
	case "6C01":
		bt := SqlDbTypeDecimal
		baseType = &bt
		fvaluehex = logcont[8:]
		l := int16(pvc.FEndIndex - pvc.FStartIndex - 4)
		length = int16Ptr(int16(parseHexInt(logcont[4:6])))
		v := int16(parseHexInt(logcont[6:8]))
		scale = &v
		fvalue = translateDecimal(data, pvc.FStartIndex+4, l, v)
	case "A501":
		bt := SqlDbTypeVarBinary
		baseType = &bt
		fvaluehex = logcont[8:]
		l := int16(parseHexInt(logcont[6:8] + logcont[4:6]))
		length = &l
		_, fvalue = d.translateVarBinary(session, data, FVarColumnInfo{InRow: true, FStartIndex: pvc.FStartIndex + 4, FEndIndex: pvc.FEndIndex})
	case "AD01":
		bt := SqlDbTypeBinary
		baseType = &bt
		fvaluehex = logcont[8:]
		l := int16(parseHexInt(logcont[6:8] + logcont[4:6]))
		length = &l
		fvalue = translateBinary(data, pvc.FStartIndex+4, l)
	case "AF01":
		bt := SqlDbTypeChar
		baseType = &bt
		fvaluehex = logcont[12:]
		l := int16(parseHexInt(logcont[6:8] + logcont[4:6]))
		length = &l
		collation = getCollationName(logcont[8:16])
		fvalue = decodeDefault(data[pvc.FStartIndex+8 : pvc.FStartIndex+8+int(l)])
	case "7A01":
		bt := SqlDbTypeSmallMoney
		baseType = &bt
		fvaluehex = logcont[4:]
		fvalue = translateSmallMoney(data, pvc.FStartIndex+2)
	case "7F01":
		bt := SqlDbTypeBigInt
		baseType = &bt
		fvaluehex = logcont[4:]
		fvalue = fmt.Sprintf("%d", int64(binary.LittleEndian.Uint64(data[pvc.FStartIndex+2:])))
	case "A701":
		bt := SqlDbTypeVarChar
		baseType = &bt
		fvaluehex = logcont[12:]
		l := int16(parseHexInt(logcont[6:8] + logcont[4:6]))
		length = &l
		collation = getCollationName(logcont[8:16])
		fvalue = decodeDefault(hexStringToBytes(fvaluehex))
	case "E701":
		bt := SqlDbTypeNVarChar
		baseType = &bt
		fvaluehex = logcont[12:]
		l := int16(parseHexInt(logcont[6:8] + logcont[4:6]) / 2)
		length = &l
		collation = getCollationName(logcont[8:16])
		fvalue = decodeUnicode(hexStringToBytes(fvaluehex))
	case "EF01":
		bt := SqlDbTypeNChar
		baseType = &bt
		fvaluehex = logcont[12:]
		l := int16(parseHexInt(logcont[6:8] + logcont[4:6]) / 2)
		length = &l
		collation = getCollationName(logcont[8:16])
		fvalue = decodeUnicode(data[pvc.FStartIndex+8 : pvc.FStartIndex+8+int(l)*2])
	}

	return fvaluehex, fvalue, baseType, length, scale, collation
}

func (d *DBLOGDML) getLOBDataHex(session *DBSession, pointer string) string {
	if len(pointer) < 28 {
		return ""
	}
	fid := pointer[:16]
	pagenum := pointer[16:24]
	filenum := pointer[24:28]
	slotnum := pointer[28:32]

	first := newFPageInfo(strings.Repeat("0", 8)+pagenum+filenum+slotnum, "INROW")
	page := d.GetPageInfo(context.Background(), session, first.FileNumPageNumHex)
	data := page.PageData
	data = stuff(data, 0, page.SlotBeginIndex[first.SlotNum]*2, "")
	data = stuff(data, 0, strings.Index(data, fid)+len(fid), "")
	storageType := data[:4]

	switch storageType {
	case "0000":
		data = stuff(data, 0, 4, "")
		cutlen := parseHexInt(data[2:4] + data[0:2])
		data = stuff(data, 0, 12, "")
		return data[:cutlen*2]
	case "0500":
		data = stuff(data, 0, 8, "")
		pageqty := parseHexInt(data[2:4] + data[0:2])
		data = stuff(data, 0, 16, "")
		pages := make([]FPageInfo, 0)
		for i := 0; i < pageqty; i++ {
			sub := data[i*12*2 : i*12*2+12*2]
			tmp := newFPageInfo(sub, "INROW")
			firstPage := d.GetPageInfo(context.Background(), session, tmp.FileNumPageNumHex)
			if firstPage.PageType == "3" {
				pages = append(pages, tmp)
				continue
			}
			if firstPage.PageType == "4" {
				pageData := firstPage.PageData
				pageData = stuff(pageData, 0, (96+16)*2, "")
				pageqty2 := parseHexInt(pageData[2:4] + pageData[0:2])
				for i2 := 0; i2 < pageqty2; i2++ {
					tmp2 := pageData[8+i2*16*2 : 8+i2*16*2+16*2]
					pages = append(pages, newFPageInfo(tmp2, "TEXT_TREE_PAGE"))
				}
			}
		}

		fvaluehex := ""
		for i, tp := range pages {
			cutlen := int(tp.Offset)
			if i > 0 {
				cutlen = int(tp.Offset - pages[i-1].Offset)
			}
			p := d.GetPageInfo(context.Background(), session, tp.FileNumPageNumHex)
			sub := p.PageData
			sub = stuff(sub, 0, p.SlotBeginIndex[tp.SlotNum]*2, "")
			sub = stuff(sub, 0, strings.Index(sub, fid)+len(fid), "")
			sub = stuff(sub, 0, 4, "")
			sub = sub[:cutlen*2]
			fvaluehex += sub
		}
		return fvaluehex
	case "0800":
		return ""
	default:
		return ""
	}
}

func (d *DBLOGDML) getLOBDataHexForTextInRow(session *DBSession, logcontents string) string {
	tmp := stuff(logcontents, 0, 12*2, "")
	pageqty := len(tmp) / 2 / 12
	pages := make([]FPageInfo, 0)
	for i := 0; i < pageqty; i++ {
		sub := tmp[i*12*2 : i*12*2+12*2]
		pages = append(pages, newFPageInfo(sub, "INROW"))
	}

	fvaluehex := ""
	for i, tp := range pages {
		cutlen := int(tp.Offset)
		if i > 0 {
			cutlen = int(tp.Offset - pages[i-1].Offset)
		}
		p := d.GetPageInfo(context.Background(), session, tp.FileNumPageNumHex)
		sub := p.PageData
		sub = stuff(sub, 0, p.SlotBeginIndex[tp.SlotNum]*2, "")
		sub = stuff(sub, 0, 14*2, "")
		sub = sub[:cutlen*2]
		fvaluehex += sub
	}
	return fvaluehex
}

// helpers

func parseHexInt(s string) int {
	v := 0
	fmt.Sscanf(s, "%x", &v)
	return v
}

func parseBinaryInt(s string) int {
	v := 0
	for _, ch := range s {
		v <<= 1
		if ch == '1' {
			v |= 1
		}
	}
	return v
}

func parseInt64(s string) int64 {
	var v int64
	fmt.Sscanf(s, "%d", &v)
	return v
}

func decodeDefault(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	reader := transform.NewReader(bytes.NewReader(b), charmap.Windows1252.NewDecoder())
	out, _ := io.ReadAll(reader)
	return strings.TrimRight(string(out), "\x00 ")
}

func decodeUnicode(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	if len(b)%2 != 0 {
		b = b[:len(b)-1]
	}
	u16 := make([]uint16, 0, len(b)/2)
	for i := 0; i < len(b); i += 2 {
		u16 = append(u16, binary.LittleEndian.Uint16(b[i:i+2]))
	}
	return strings.TrimRight(string(utf16.Decode(u16)), "\x00 ")
}

func ternaryInt(cond bool, a, b int) int {
	if cond {
		return a
	}
	return b
}

func ternaryString(cond bool, a, b string) string {
	if cond {
		return a
	}
	return b
}

func intPtrDefault(p *int) int {
	if p == nil {
		return 0
	}
	return *p
}

func int16PtrDefault(p *int16) int16 {
	if p == nil {
		return 0
	}
	return *p
}

func int16Ptr(v int16) *int16 {
	vv := v
	return &vv
}

func int16PtrFromInt(v int) *int16 {
	vv := int16(v)
	return &vv
}

func intPtrToString(p *int) string {
	if p == nil {
		return ""
	}
	return fmt.Sprintf("%d", *p)
}

func int64PtrToString(p *int64) string {
	if p == nil {
		return ""
	}
	return fmt.Sprintf("%d", *p)
}

func (d *DBLOGDML) currentSession() *DBSession {
	return d.session
}

func safeLike(s string) string {
	if len(s) > 3998 {
		return s[:3998]
	}
	return s
}

func stringSliceContains(list []string, v string) bool {
	for _, s := range list {
		if s == v {
			return true
		}
	}
	return false
}

func stringSliceEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (d *DBLOGDML) queryInt(ctx context.Context, session *DBSession, sqlText string) (int, error) {
	var row *sql.Row
	if session != nil {
		row = session.QueryRowContext(ctx, sqlText)
	} else {
		row = d.DB.QueryRowContext(ctx, sqlText)
	}
	var v sql.NullInt64
	if err := row.Scan(&v); err != nil {
		return 0, err
	}
	if !v.Valid {
		return 0, nil
	}
	return int(v.Int64), nil
}

func (d *DBLOGDML) queryTransactionTimeDirect(ctx context.Context, session *DBSession, transactionID string) (string, string, error) {
	query := "select BeginTime=substring(isnull(min([Begin Time]),max([End Time])),1,19), " +
		"EndTime=substring(isnull(max([End Time]),min([Begin Time])),1,19) " +
		"from sys.fn_dblog(null,null) where [Transaction ID]=@txid;"
	var beginTime, endTime sql.NullString
	if session != nil {
		row := session.QueryRowContext(ctx, query, sql.Named("txid", transactionID))
		if err := row.Scan(&beginTime, &endTime); err != nil {
			return "", "", err
		}
		return beginTime.String, endTime.String, nil
	}
	row := d.DB.QueryRowContext(ctx, query, sql.Named("txid", transactionID))
	if err := row.Scan(&beginTime, &endTime); err != nil {
		return "", "", err
	}
	return beginTime.String, endTime.String, nil
}
