package dblog

import (
	"bufio"
	"embed"
	"strings"
)

//go:embed collation_map.txt
var collationData embed.FS

var collationMap map[string]string

func getCollationName(hex string) string {
	if collationMap == nil {
		loadCollationMap()
	}
	hex = strings.ToUpper(hex)
	if v, ok := collationMap[hex]; ok {
		return v
	}
	return ""
}

func loadCollationMap() {
	collationMap = make(map[string]string)
	f, err := collationData.Open("collation_map.txt")
	if err != nil {
		return
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, "=", 2)
		if len(parts) != 2 {
			continue
		}
		collationMap[strings.ToUpper(parts[0])] = parts[1]
	}
}
