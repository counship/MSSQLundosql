package dblog

type SqlDbType int

const (
	SqlDbTypeUnknown SqlDbType = iota
	SqlDbTypeBigInt
	SqlDbTypeBinary
	SqlDbTypeBit
	SqlDbTypeChar
	SqlDbTypeDate
	SqlDbTypeDateTime
	SqlDbTypeDateTime2
	SqlDbTypeDateTimeOffset
	SqlDbTypeDecimal
	SqlDbTypeFloat
	SqlDbTypeImage
	SqlDbTypeInt
	SqlDbTypeMoney
	SqlDbTypeNChar
	SqlDbTypeNText
	SqlDbTypeNVarChar
	SqlDbTypeReal
	SqlDbTypeSmallDateTime
	SqlDbTypeSmallInt
	SqlDbTypeSmallMoney
	SqlDbTypeVariant
	SqlDbTypeText
	SqlDbTypeTime
	SqlDbTypeTimestamp
	SqlDbTypeTinyInt
	SqlDbTypeUniqueIdentifier
	SqlDbTypeVarBinary
	SqlDbTypeVarChar
	SqlDbTypeXML
)

func sqlDbTypeFromName(name string) SqlDbType {
	switch name {
	case "bigint":
		return SqlDbTypeBigInt
	case "binary":
		return SqlDbTypeBinary
	case "bit":
		return SqlDbTypeBit
	case "char":
		return SqlDbTypeChar
	case "date":
		return SqlDbTypeDate
	case "datetime":
		return SqlDbTypeDateTime
	case "datetime2":
		return SqlDbTypeDateTime2
	case "datetimeoffset":
		return SqlDbTypeDateTimeOffset
	case "decimal":
		return SqlDbTypeDecimal
	case "float":
		return SqlDbTypeFloat
	case "geography", "geometry", "hierarchyid":
		return SqlDbTypeVarBinary
	case "image":
		return SqlDbTypeImage
	case "int":
		return SqlDbTypeInt
	case "money":
		return SqlDbTypeMoney
	case "nchar":
		return SqlDbTypeNChar
	case "ntext":
		return SqlDbTypeNText
	case "numeric":
		return SqlDbTypeDecimal
	case "nvarchar", "sysname":
		return SqlDbTypeNVarChar
	case "real":
		return SqlDbTypeReal
	case "smalldatetime":
		return SqlDbTypeSmallDateTime
	case "smallint":
		return SqlDbTypeSmallInt
	case "smallmoney":
		return SqlDbTypeSmallMoney
	case "sql_variant":
		return SqlDbTypeVariant
	case "text":
		return SqlDbTypeText
	case "time":
		return SqlDbTypeTime
	case "timestamp":
		return SqlDbTypeTimestamp
	case "tinyint":
		return SqlDbTypeTinyInt
	case "uniqueidentifier":
		return SqlDbTypeUniqueIdentifier
	case "varbinary":
		return SqlDbTypeVarBinary
	case "varchar":
		return SqlDbTypeVarChar
	case "xml":
		return SqlDbTypeXML
	default:
		return SqlDbTypeUnknown
	}
}
