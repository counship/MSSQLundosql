package dblog

type DatabaseLog struct {
	LSN           string `json:"LSN"`
	Type          string `json:"Type"`
	TransactionID string `json:"TransactionID"`
	BeginTime     string `json:"BeginTime"`
	EndTime       string `json:"EndTime"`
	ObjectName    string `json:"ObjectName"`
	Operation     string `json:"Operation"`
	RedoSQL       string `json:"RedoSQL"`
	UndoSQL       string `json:"UndoSQL"`
	Message       string `json:"Message"`
}
