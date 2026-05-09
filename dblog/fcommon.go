package dblog

import (
	"encoding/hex"
	"fmt"
	"strings"
)

func stuff(s string, begin int, length int, repl string) string {
	if begin < 0 {
		begin = 0
	}
	if begin > len(s) {
		begin = len(s)
	}
	end := begin + length
	if end > len(s) {
		end = len(s)
	}
	return s[:begin] + repl + s[end:]
}

func reverseString(s string) string {
	r := []rune(s)
	for i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {
		r[i], r[j] = r[j], r[i]
	}
	return string(r)
}

func hexStringToBytes(s string) []byte {
	s = strings.TrimSpace(s)
	if len(s)%2 != 0 {
		return []byte{}
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return []byte{}
	}
	return b
}

func bytesToHexString(b []byte) string {
	if b == nil {
		return ""
	}
	return strings.ToUpper(hex.EncodeToString(b))
}

func hexStringToBinaryString(hexStr string) string {
	var sb strings.Builder
	for i := 0; i < len(hexStr); i++ {
		v := hexStr[i]
		sb.WriteString(fmt.Sprintf("%04b", fromHexNibble(v)))
	}
	return sb.String()
}

func fromHexNibble(b byte) byte {
	switch {
	case b >= '0' && b <= '9':
		return b - '0'
	case b >= 'a' && b <= 'f':
		return 10 + b - 'a'
	case b >= 'A' && b <= 'F':
		return 10 + b - 'A'
	default:
		return 0
	}
}

func byteToBinaryString(b byte) string {
	return fmt.Sprintf("%08b", b)
}
