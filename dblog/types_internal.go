package dblog

import (
	"fmt"
	"strings"
)

type TableInformation struct {
	PrimaryKeyColumns      []string
	ClusteredIndexColumns  []string
	IdentityColumn         string
	IsHeapTable            bool
	AllocUnitName          string
	TextInRow              int
}

type TableColumn struct {
	ColumnID   int16
	ColumnName string
	DataType   SqlDbType
	CSDataType string
	Length     int16
	Precision  int16
	Scale      int16
	Value      any
	ValueHex   string
	LogContents string
	LogContentsStartIndex int
	LogContentsEndIndex int
	LogContentsEndIndexHex string
	Oth        string
	IsNull     bool
	IsNullable bool
	IsComputed bool
	IsVarLenDataType bool
	IsExists   bool
	LeafOffset int16
	LeafNullBit int16
	VariantBaseType *SqlDbType
	VariantScale *int16
	VariantLength *int16
	VariantCollation string
}

func newTableColumn(cid int16, name string, dtype SqlDbType, length int16, precision int16, scale int16, leafOffset int16, leafNullBit int16, isNullable bool, isComputed bool) TableColumn {
	col := TableColumn{
		ColumnID: cid,
		ColumnName: name,
		DataType: dtype,
		Length: length,
		Precision: precision,
		Scale: scale,
		LeafOffset: leafOffset,
		LeafNullBit: leafNullBit,
		IsNullable: isNullable,
		IsComputed: isComputed,
		IsExists: name != "",
	}

	switch dtype {
	case SqlDbTypeVarChar, SqlDbTypeNVarChar, SqlDbTypeVarBinary, SqlDbTypeVariant, SqlDbTypeXML, SqlDbTypeImage, SqlDbTypeText, SqlDbTypeNText:
		col.IsVarLenDataType = true
	default:
		col.IsVarLenDataType = false
	}

	switch dtype {
	case SqlDbTypeVarChar, SqlDbTypeNVarChar, SqlDbTypeChar, SqlDbTypeNChar, SqlDbTypeText:
		col.CSDataType = "System.String"
	case SqlDbTypeInt, SqlDbTypeSmallInt, SqlDbTypeTinyInt, SqlDbTypeBigInt:
		col.CSDataType = "System.Int32"
	case SqlDbTypeDateTime, SqlDbTypeDateTime2, SqlDbTypeSmallDateTime, SqlDbTypeDate:
		col.CSDataType = "System.DateTime"
	case SqlDbTypeBinary, SqlDbTypeVarBinary:
		col.CSDataType = "System.Object"
	default:
		col.CSDataType = ""
	}

	return col
}

type FLOG struct {
	CurrentLSN string
	Operation string
	Context string
	TransactionID string
	AllocUnitId *int64
	AllocUnitName string
	PageID string
	SlotID *int
	RowLogContents0 []byte
	RowLogContents1 []byte
	RowLogContents2 []byte
	RowLogContents3 []byte
	RowLogContents4 []byte
	LogRecord []byte
	ModifySize *int16
	OffsetInRow *int16
}

type FVarColumnInfo struct {
	FIndex int16
	FLogContents string
	FStartIndex int
	FEndIndex int
	FEndIndexHex string
	InRow bool
}

type FPageInfo struct {
	Offset int64
	PageNum int64
	FileNum int
	SlotNum int
	FileNumPageNumHex string
	PageData string
	PageType string
	SlotCnt int
	SlotBeginIndex []int
}

func newFPageInfo(ppageinfo string, from string) FPageInfo {
	if from == "" {
		from = "INROW"
	}
	var offsetStr, pageNumStr, fileNumStr, slotNumStr string
	if from == "INROW" {
		offsetStr = ppageinfo[0:8]
		pageNumStr = ppageinfo[8:16]
		fileNumStr = ppageinfo[16:20]
		slotNumStr = ppageinfo[20:24]
	} else {
		offsetStr = ppageinfo[0:8]
		pageNumStr = ppageinfo[16:24]
		fileNumStr = ppageinfo[24:28]
		slotNumStr = ppageinfo[28:32]
	}

	offset := parseHexInt64(offsetStr[6:8] + offsetStr[4:6] + offsetStr[2:4] + offsetStr[0:2])
	pageNum := parseHexInt64(pageNumStr[6:8] + pageNumStr[4:6] + pageNumStr[2:4] + pageNumStr[0:2])
	fileNum := int(parseHexInt64(fileNumStr[2:4] + fileNumStr[0:2]))
	slotNum := int(parseHexInt64(slotNumStr[2:4] + slotNumStr[0:2]))

	fileNumPageHex := strings.ToUpper(fileNumStr[2:4] + fileNumStr[0:2] + ":" + pageNumStr[6:8] + pageNumStr[4:6] + pageNumStr[2:4] + pageNumStr[0:2])

	return FPageInfo{
		Offset: offset,
		PageNum: pageNum,
		FileNum: fileNum,
		SlotNum: slotNum,
		FileNumPageNumHex: fileNumPageHex,
	}
}

func parseHexInt64(s string) int64 {
	var v int64
	_, _ = fmt.Sscanf(strings.ToLower(s), "%x", &v)
	return v
}
