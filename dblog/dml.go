package dblog

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"time"
)

type DBLOGDML struct {
	DB           *DatabaseOperation
	DatabaseName string
	SchemaName   string
	TableName    string
	LogFile      string
	TableColumns []TableColumn
	TableInfos   TableInformation
	LobPageData  map[string]FPageInfo
	DTLogs       []FLOG
	session      *DBSession
}

func NewDBLOGDML(databaseName, schemaName, tableName string, db *DatabaseOperation, logFile string) (*DBLOGDML, error) {
	d := &DBLOGDML{
		DB:           db,
		DatabaseName: databaseName,
		SchemaName:   schemaName,
		TableName:    tableName,
		LogFile:      logFile,
		LobPageData:  make(map[string]FPageInfo),
	}

	info, cols, err := d.GetTableInfo(schemaName, tableName)
	if err != nil {
		return nil, err
	}
	d.TableInfos = info
	d.TableColumns = cols

	return d, nil
}

func (d *DBLOGDML) queryTransactionTime(ctx context.Context, session *DBSession, transactionID string) (string, string, error) {
	query := "select top 1 BeginTime=substring(BeginTime,1,19), EndTime=substring(EndTime,1,19) from #TransactionList where TransactionID=@txid;"
	if session == nil {
		row := d.DB.QueryRowContext(ctx, query, sql.Named("txid", transactionID))
		var beginTime, endTime sql.NullString
		if err := row.Scan(&beginTime, &endTime); err != nil {
			return "", "", err
		}
		return beginTime.String, endTime.String, nil
	}
	row := session.QueryRowContext(ctx, query, sql.Named("txid", transactionID))
	var beginTime, endTime sql.NullString
	if err := row.Scan(&beginTime, &endTime); err != nil {
		return "", "", err
	}
	return beginTime.String, endTime.String, nil
}

func (a *DatabaseLogAnalyzer) readLogDML(ctx context.Context, startTime, endTime, objectName string) ([]DatabaseLog, error) {
	schemaName := ""
	tableName := ""
	if objectName != "" {
		parts := strings.SplitN(objectName, ".", 2)
		if len(parts) == 2 {
			schemaName = parts[0]
			tableName = parts[1]
		} else {
			schemaName = "dbo"
			tableName = parts[0]
		}
	}

	session, err := a.DB.OpenSession(ctx)
	if err != nil {
		return nil, err
	}
	defer session.Close()

	txnCTE := "with txn as ( " +
		"select [Transaction ID] as TransactionID, " +
		"       isnull(min([Begin Time]),max([End Time])) as BeginTime, " +
		"       isnull(max([End Time]),min([Begin Time])) as EndTime, " +
		"       min([Current LSN]) as BeginLSN, " +
		"       max([Current LSN]) as EndLSN " +
		" from sys.fn_dblog(null,null) a " +
		" where a.[Transaction ID]<>N'0000:00000000' " +
		" and exists(select 1 from sys.fn_dblog(null,null) b where b.[Transaction ID]=a.[Transaction ID] and b.Operation=N'LOP_COMMIT_XACT') " +
		" group by a.[Transaction ID] " +
		" having cast(min(a.[Begin Time]) as datetime) between @start and @end " +
		" or cast(max(a.[End Time]) as datetime) between @start and @end " +
		") "

	a.ReadPercent += 5
	logf("transaction list built for start=%s end=%s", startTime, endTime)

	lsnQuery := txnCTE + "select 'StartLSN'=cast(cast(convert(varbinary,substring(t.StartLSN,1,8),2) as bigint) as varchar)+':' +" +
		" cast(cast(convert(varbinary,substring(t.StartLSN,10,8),2) as bigint) as varchar)+':' +" +
		" cast(cast(convert(varbinary,substring(t.StartLSN,19,4),2) as bigint) as varchar), " +
		" 'EndLSN'=cast(cast(convert(varbinary,substring(t.EndLSN,1,8),2) as bigint) as varchar)+':' +" +
		" cast(cast(convert(varbinary,substring(t.EndLSN,10,8),2) as bigint) as varchar)+':' +" +
		" cast(cast(convert(varbinary,substring(t.EndLSN,19,4),2) as bigint) as varchar), " +
		" 'EndLSNvar'=EndLSN " +
		" from (select 'StartLSN'=cast(min(BeginLSN) as varchar),'EndLSN'=cast(max(EndLSN) as varchar) from txn) t; "
	row := session.QueryRowContext(ctx, lsnQuery, sql.Named("start", startTime), sql.Named("end", endTime))
	var startLSN, endLSN, endLSNVar sql.NullString
	if err := row.Scan(&startLSN, &endLSN, &endLSNVar); err != nil {
		return nil, err
	}

	startLSNVal := "null"
	endLSNVal := "null"
	endLSNVarVal := ""
	if startLSN.Valid {
		startLSNVal = "'" + startLSN.String + "'"
	}
	if endLSN.Valid {
		endLSNVal = "'" + endLSN.String + "'"
	}
	if endLSNVar.Valid {
		endLSNVarVal = "'" + endLSNVar.String + "'"
	}

	if err := session.ExecContext(ctx, "if object_id('tempdb..#LogList') is not null drop table #LogList;"); err != nil {
		return nil, err
	}
	if err := session.ExecContext(ctx, "select *,istail=cast(0 as bit) into #LogList from sys.fn_dblog(null,null) t where 1=2;"); err != nil {
		return nil, err
	}

	insertSQL := txnCTE +
		" insert into #LogList " +
		"select *,istail=0 " +
		" from sys.fn_dblog(" + startLSNVal + ", " + endLSNVal + ") t " +
		" where [Transaction ID] in(select [TransactionID] from txn) " +
		" and [Context] in('LCX_HEAP','LCX_CLUSTERED','LCX_MARK_AS_GHOST','LCX_TEXT_TREE','LCX_TEXT_MIX') " +
		" and [Operation] in('LOP_INSERT_ROWS','LOP_DELETE_ROWS','LOP_MODIFY_ROW','LOP_MODIFY_COLUMNS') " +
		" and [AllocUnitName]<>'Unknown Alloc Unit' " +
		" and [AllocUnitName] not like 'sys.%' " +
		" and [AllocUnitName] is not null "

	if tableName != "" {
		insertSQL += " and case when parsename([AllocUnitName],3) is not null then parsename([AllocUnitName],2) else parsename([AllocUnitName],1) end='" + tableName + "' " +
			" and case when parsename([AllocUnitName],3) is not null then parsename([AllocUnitName],3) else parsename([AllocUnitName],2) end='" + schemaName + "' "
	}

	insertSQL += "union all " +
		"select *,istail=1 " +
		"   from sys.fn_dblog(null,null) t " +
		"   where [Current LSN]>" + endLSNVarVal +
		"   and [Context] in('LCX_HEAP','LCX_CLUSTERED','LCX_MARK_AS_GHOST','LCX_TEXT_TREE','LCX_TEXT_MIX') " +
		"   and [Operation] in('LOP_MODIFY_ROW','LOP_MODIFY_COLUMNS') " +
		"   and [AllocUnitName]<>'Unknown Alloc Unit' " +
		"   and [AllocUnitName] not like 'sys.%' " +
		"   and [AllocUnitName] is not null "

	if tableName != "" {
		insertSQL += " and case when parsename([AllocUnitName],3) is not null then parsename([AllocUnitName],2) else parsename([AllocUnitName],1) end='" + tableName + "' " +
			" and case when parsename([AllocUnitName],3) is not null then parsename([AllocUnitName],3) else parsename([AllocUnitName],2) end='" + schemaName + "' "
	}

	if err := session.ExecContext(ctx, insertSQL, sql.Named("start", startTime), sql.Named("end", endTime)); err != nil {
		return nil, err
	}
	logf("log list loaded")

	_ = session.ExecContext(ctx, fmt.Sprintf("alter table #LogList add constraint pk#LogList%s primary key clustered ([Current LSN]);", newGuid()))

	// temp tables for page parsing (used by DBLOGDML)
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

	tableListQuery := "select distinct 'TableName'=case when parsename([AllocUnitName],3) is not null then parsename([AllocUnitName],2) else parsename([AllocUnitName],1) end, " +
		"              'SchemaName'=case when parsename([AllocUnitName],3) is not null then parsename([AllocUnitName],3) else parsename([AllocUnitName],2) end " +
		" from #LogList where istail=0; "

	tableRows, err := session.QueryContext(ctx, tableListQuery)
	if err != nil {
		return nil, err
	}
	defer tableRows.Close()

	var tablePairs []struct{ schema, table string }
	for tableRows.Next() {
		var tn, sn sql.NullString
		if err := tableRows.Scan(&tn, &sn); err != nil {
			return nil, err
		}
		tablePairs = append(tablePairs, struct{ schema, table string }{schema: sn.String, table: tn.String})
	}
	if err := tableRows.Err(); err != nil {
		return nil, err
	}

	a.ReadPercent += 5

	logQuery := "select [Current LSN] as CurrentLSN, [Transaction ID] as TransactionID, [Operation] as Operation, [Context] as Context, " +
		" [AllocUnitId] as AllocUnitId, [AllocUnitName] as AllocUnitName, [Page ID] as PageID, [Slot ID] as SlotID, " +
		" [RowLog Contents 0] as R0, [RowLog Contents 1] as R1, [RowLog Contents 2] as R2, [RowLog Contents 3] as R3, [RowLog Contents 4] as R4, " +
		" [Log Record] as LogRecord, [Modify Size] as ModifySize, [Offset in Row] as OffsetInRow from #LogList;"
	logRows, err := session.QueryContext(ctx, logQuery)
	if err != nil {
		return nil, err
	}
	defer logRows.Close()

	allLogs, err := scanFLOGRows(logRows)
	if err != nil {
		return nil, err
	}

	logs := make([]DatabaseLog, 0)

	for _, tp := range tablePairs {
		if tp.table == "" || tp.schema == "" {
			continue
		}

		dml, err := NewDBLOGDML(a.DB.DatabaseName, tp.schema, tp.table, a.DB, a.LogFile)
		if err != nil {
			return nil, err
		}
		// share the same session so temp tables stay visible
		dml.session = session

		allocPrefix := tp.schema + "." + tp.table
		dmlLogs := make([]FLOG, 0)
		for _, l := range allLogs {
			if l.AllocUnitName == allocPrefix || strings.HasPrefix(l.AllocUnitName, allocPrefix+".") {
				dmlLogs = append(dmlLogs, l)
			}
		}
		if len(dmlLogs) == 0 {
			continue
		}
		dml.DTLogs = dmlLogs

		tmp, err := dml.AnalyzeLog(ctx, startLSNVal, endLSNVal)
		if err != nil {
			return nil, err
		}
		logs = append(logs, tmp...)
	}

	sort.Slice(logs, func(i, j int) bool {
		if logs[i].TransactionID == logs[j].TransactionID {
			return logs[i].LSN < logs[j].LSN
		}
		return logs[i].TransactionID < logs[j].TransactionID
	})

	a.ReadPercent = 95
	return logs, nil
}

func scanFLOGRows(rows *sql.Rows) ([]FLOG, error) {
	logs := make([]FLOG, 0)
	for rows.Next() {
		var (
			currentLSN    sql.NullString
			transactionID sql.NullString
			operation     sql.NullString
			contextVal    sql.NullString
			allocUnitId   sql.NullInt64
			allocUnitName sql.NullString
			pageID        sql.NullString
			slotID        sql.NullInt64
			r0, r1, r2, r3, r4 []byte
			logRecord     []byte
			modifySize    sql.NullInt64
			offsetInRow   sql.NullInt64
		)

		if err := rows.Scan(&currentLSN, &transactionID, &operation, &contextVal, &allocUnitId, &allocUnitName, &pageID, &slotID, &r0, &r1, &r2, &r3, &r4, &logRecord, &modifySize, &offsetInRow); err != nil {
			return nil, err
		}

		var slotPtr *int
		if slotID.Valid {
			v := int(slotID.Int64)
			slotPtr = &v
		}
		var allocPtr *int64
		if allocUnitId.Valid {
			v := allocUnitId.Int64
			allocPtr = &v
		}
		var modifyPtr *int16
		if modifySize.Valid {
			v := int16(modifySize.Int64)
			modifyPtr = &v
		}
		var offsetPtr *int16
		if offsetInRow.Valid {
			v := int16(offsetInRow.Int64)
			offsetPtr = &v
		}

		logs = append(logs, FLOG{
			CurrentLSN:      currentLSN.String,
			TransactionID:   transactionID.String,
			Operation:       operation.String,
			Context:         contextVal.String,
			AllocUnitId:     allocPtr,
			AllocUnitName:   allocUnitName.String,
			PageID:          pageID.String,
			SlotID:          slotPtr,
			RowLogContents0: r0,
			RowLogContents1: r1,
			RowLogContents2: r2,
			RowLogContents3: r3,
			RowLogContents4: r4,
			LogRecord:       logRecord,
			ModifySize:      modifyPtr,
			OffsetInRow:     offsetPtr,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return logs, nil
}

func (d *DBLOGDML) GetTableInfo(schemaName, tableName string) (TableInformation, []TableColumn, error) {
	info := TableInformation{}

	pkSQL := "select primarykeycolumn=c.name " +
		" from sys.indexes a " +
		" join sys.index_columns b on a.object_id=b.object_id and a.index_id=b.index_id " +
		" join sys.columns c on b.object_id=c.object_id and b.column_id=c.column_id " +
		" join sys.objects d on a.object_id=d.object_id " +
		" join sys.schemas s on d.schema_id=s.schema_id " +
		" where a.is_primary_key=1 " +
		" and s.name=@schema " +
		" and d.type='U' " +
		" and d.name=@table " +
		" order by b.key_ordinal; "

	pkRows, err := d.DB.QueryContext(context.Background(), pkSQL, sql.Named("schema", schemaName), sql.Named("table", tableName))
	if err != nil {
		return info, nil, err
	}
	info.PrimaryKeyColumns, err = scanStringList(pkRows)
	if err != nil {
		return info, nil, err
	}

	clusterSQL := "select clusteredindexcolumn=c.name " +
		"  from sys.indexes a " +
		"  join sys.index_columns b on a.object_id=b.object_id and a.index_id=b.index_id " +
		"  join sys.columns c on b.object_id=c.object_id and b.column_id=c.column_id " +
		"  join sys.objects d on a.object_id=d.object_id " +
		"  join sys.schemas s on d.schema_id=s.schema_id " +
		"  where a.index_id<=1 " +
		"  and a.type=1 " +
		" and s.name=@schema " +
		"  and d.type='U' " +
		" and d.name=@table " +
		"  order by b.key_ordinal; "

	clusterRows, err := d.DB.QueryContext(context.Background(), clusterSQL, sql.Named("schema", schemaName), sql.Named("table", tableName))
	if err != nil {
		return info, nil, err
	}
	info.ClusteredIndexColumns, err = scanStringList(clusterRows)
	if err != nil {
		return info, nil, err
	}

	identitySQL := "select identitycolumn=a.name " +
		"  from sys.columns a " +
		"  join sys.objects b on a.object_id=b.object_id " +
		"  join sys.schemas s on b.schema_id=s.schema_id " +
		"  where a.is_identity=1 " +
		" and s.name=@schema " +
		"  and b.type='U' " +
		" and b.name=@table; "
	row := d.DB.QueryRowContext(context.Background(), identitySQL, sql.Named("schema", schemaName), sql.Named("table", tableName))
	var identity sql.NullString
	_ = row.Scan(&identity)
	info.IdentityColumn = identity.String

	heapSQL := "select isheaptable=cast(case when exists(select 1 " +
		"                                     from sys.tables t " +
		"                                     join sys.schemas s on t.schema_id=s.schema_id " +
		"                                     join sys.indexes i on t.object_id=i.object_id " +
		"                                    where s.name=@schema " +
		"                                    and t.name=@table " +
		"                                     and i.index_id=0) then 1 else 0 end as bit); "
	row = d.DB.QueryRowContext(context.Background(), heapSQL, sql.Named("schema", schemaName), sql.Named("table", tableName))
	var heap sql.NullBool
	_ = row.Scan(&heap)
	info.IsHeapTable = heap.Valid && heap.Bool

	allocSQL := "select allocunitname=isnull(d.name,N'') " +
		"  from sys.tables a " +
		"  join sys.schemas s on a.schema_id=s.schema_id " +
		"  join sys.indexes d on a.object_id=d.object_id " +
		"  where d.type in(0,1) " +
		" and s.name=@schema " +
		" and a.name=@table; "
	row = d.DB.QueryRowContext(context.Background(), allocSQL, sql.Named("schema", schemaName), sql.Named("table", tableName))
	var alloc sql.NullString
	_ = row.Scan(&alloc)
	info.AllocUnitName = alloc.String

	textSQL := "select textinrow=a.text_in_row_limit " +
		"  from sys.tables a " +
		"  join sys.schemas s on a.schema_id=s.schema_id " +
		" where s.name=@schema " +
		" and a.name=@table; "
	row = d.DB.QueryRowContext(context.Background(), textSQL, sql.Named("schema", schemaName), sql.Named("table", tableName))
	var textInRow sql.NullInt64
	_ = row.Scan(&textInRow)
	if textInRow.Valid {
		info.TextInRow = int(textInRow.Int64)
	}

	layoutSQL := "select cast((" +
		"select ColumnID,ColumnName,DataType,Length,Precision,Nullable,Scale,IsComputed,LeafOffset,LeafNullBit " +
		" from (select 'ColumnID'=b.column_id, " +
		"              'ColumnName'=b.name, " +
		"              'DataType'=c.name, " +
		"              'Length'=b.max_length, " +
		"              'Precision'=b.precision, " +
		"              'Nullable'=b.is_nullable, " +
		"              'Scale'=b.scale, " +
		"              'IsComputed'=b.is_computed, " +
		"              'LeafOffset'=isnull(d2.leaf_offset,0), " +
		"              'LeafNullBit'=isnull(d2.leaf_null_bit,0) " +
		"       from sys.tables a " +
		"       join sys.schemas s on a.schema_id=s.schema_id " +
		"       join sys.columns b on a.object_id=b.object_id " +
		"       join sys.systypes c on b.system_type_id=c.xtype and b.user_type_id=c.xusertype " +
		"       outer apply (select d.leaf_offset,d.leaf_null_bit " +
		"                    from sys.system_internals_partition_columns d " +
		"                    where d.partition_column_id=b.column_id " +
		"                    and d.partition_id in (select partitionss.partition_id " +
		"                                           from sys.allocation_units allocunits " +
		"                                           join sys.partitions partitionss on (allocunits.type in(1, 3) and allocunits.container_id=partitionss.hobt_id) " +
		"                                                                              or (allocunits.type=2 and allocunits.container_id=partitionss.partition_id) " +
		"                                           where partitionss.object_id=a.object_id and partitionss.index_id<=1)) d2 " +
		"      where s.name=@schema and a.name=@table) t " +
		" order by ColumnID " +
		" for xml raw('Column'),root('ColumnList') " +
		") as nvarchar(max)); "

	layoutRow := d.DB.QueryRowContext(context.Background(), layoutSQL, sql.Named("schema", schemaName), sql.Named("table", tableName))
	var layoutXML sql.NullString
	if err := layoutRow.Scan(&layoutXML); err != nil {
		return info, nil, err
	}

	cols, err := AnalyzeTableLayout(layoutXML.String)
	if err != nil {
		return info, nil, err
	}

	return info, cols, nil
}

func AnalyzeTableLayout(layoutXML string) ([]TableColumn, error) {
	if layoutXML == "" {
		return []TableColumn{}, nil
	}

	tokens := strings.Split(layoutXML, "<Column")
	cols := make([]TableColumn, 0)
	for _, tok := range tokens {
		if !strings.Contains(tok, "ColumnID=") {
			continue
		}
		attrEnd := strings.Index(tok, "/>")
		if attrEnd == -1 {
			continue
		}
		attrText := tok[:attrEnd]
		attrs := parseXMLAttrs(attrText)
		cid := parseInt16(attrs["ColumnID"])
		name := attrs["ColumnName"]
		dtype := sqlDbTypeFromName(attrs["DataType"])
		length := parseInt16(attrs["Length"])
		precision := parseInt16(attrs["Precision"])
		scale := parseInt16(attrs["Scale"])
		leafOffset := parseInt16(attrs["LeafOffset"])
		leafNullBit := parseInt16(attrs["LeafNullBit"])
		isNullable := attrs["Nullable"] == "1"
		isComputed := attrs["IsComputed"] != "0"

		cols = append(cols, newTableColumn(cid, name, dtype, length, precision, scale, leafOffset, leafNullBit, isNullable, isComputed))
	}

	return cols, nil
}

func parseXMLAttrs(attrText string) map[string]string {
	attrs := make(map[string]string)
	parts := strings.Fields(attrText)
	for _, part := range parts {
		if !strings.Contains(part, "=") {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		key := kv[0]
		val := strings.Trim(kv[1], "\"'")
		attrs[key] = val
	}
	return attrs
}

func parseInt16(s string) int16 {
	var v int16
	_, _ = fmt.Sscanf(s, "%d", &v)
	return v
}

func scanStringList(rows *sql.Rows) ([]string, error) {
	defer rows.Close()
	result := make([]string, 0)
	for rows.Next() {
		var s sql.NullString
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		if s.Valid {
			result = append(result, s.String)
		}
	}
	return result, rows.Err()
}

func newGuid() string {
	// lightweight unique token (used only for temp constraint name)
	return strings.ReplaceAll(fmt.Sprintf("%d", time.Now().UnixNano()), "-", "")
}
