package mt5

import (
	"bufio"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
)

// Field order, widths, and array boundaries follow Real41 WebTerminal build
// 6230. Numbered names preserve the wire index where semantics are unknown.
type fieldSpec struct {
	name, kind string
	size       int
}

var headerSchema = []fieldSpec{
	{"account_type", "uint8", 1},
	{"rights", "int32", 4},
	{"flags", "int32", 4},
	{"balance", "float64", 8},
	{"credit", "float64", 8},
	{"currency", "utf16le", 64},
	{"currency_digits", "uint32", 4},
	{"leverage", "uint32", 4},
	{"account_name", "utf16le", 256},
	{"server_build", "uint16", 2},
	{"server_name", "utf16le", 128},
	{"company", "utf16le", 256},
	{"timezone_shift", "int32", 4},
	{"daylight_mode", "int8", 1},
	{"margin_mode", "uint32", 4},
	{"free_margin_mode", "uint32", 4},
	{"margin_call_threshold", "float64", 8},
	{"stop_out_threshold", "float64", 8},
	{"threshold_unit", "uint32", 4},
	{"field_19", "float64", 8},
	{"profit_mode", "uint32", 4},
	{"blocked_profit", "float64", 8},
	{"commission_component_22", "float64", 8},
	{"commission_component_23", "float64", 8},
	{"password_min", "uint32", 4},
	{"otp_status", "uint32", 4},
}

var symbolOverrideSchema = []fieldSpec{
	{"path", "utf16le", 256},
	{"field_01_Ia", "int32", 4},
	{"field_02_Cb", "int32", 4},
	{"field_03_ac", "uint32", 4},
	{"field_04_mf", "int32", 4},
	{"field_05_$h", "int32", 4},
	{"field_06_ia", "uint32", 4},
	{"field_07_Qa", "uint32", 4},
	{"field_08_Pb", "uint32", 4},
	{"field_09_bb", "uint32", 4},
	{"field_10_fi", "uint32", 4},
	{"field_11_ze", "uint32", 4},
	{"field_12_bi", "uint32", 4},
	{"field_13_lf", "uint32", 4},
	{"field_14_di", "uint32", 4},
	{"field_15_ci", "uint32", 4},
	{"field_16_wb", "uint64", 8},
	{"field_17_ai", "uint32", 4},
	{"field_18_ei", "uint32", 4},
	{"field_19_Zh", "uint32", 4},
	{"field_20_De", "uint64", 8},
	{"field_21_Ld", "uint64", 8},
	{"field_22_Md", "uint64", 8},
	{"field_23_Ce", "uint64", 8},
	{"field_24_fe", "uint32", 4},
	{"margin_initial", "float64", 8},
	{"margin_maintenance", "float64", 8},
	{"field_27_Lb", "float64[]", 64},
	{"field_28_Mb", "float64[]", 64},
	{"field_29_Oa", "float64", 8},
	{"field_30_yc", "float64", 8},
	{"field_31_Za", "float64", 8},
	{"field_32_Hd", "uint32", 4},
	{"field_33_hg", "float64", 8},
	{"field_34_ig", "float64", 8},
	{"field_35_re", "int32", 4},
	{"field_36_ke", "uint32", 4},
	{"field_37_zd", "uint32", 4},
	{"field_38_qe", "float64[]", 56},
}

var ruleSchema = []fieldSpec{
	{"path", "utf16le", 256},
	{"field_01_zj", "uint32", 4},
	{"field_02_Yf", "utf16le", 32},
	{"field_03_Km", "uint32", 4},
}
var ruleBandSchema = []fieldSpec{
	{"field_00_Bd", "float64", 8},
	{"field_01_Cd", "float64", 8},
	{"field_02_Ye", "float64", 8},
	{"field_03_Ze", "float64", 8},
}
var feeRuleSchema = []fieldSpec{
	{"path", "utf16le", 256},
	{"mode", "uint32", 4},
	{"field_02_bm", "uint32", 4},
	{"field_03_Zl", "uint32", 4},
	{"field_04_$l", "utf16le", 32},
	{"field_05_am", "uint32", 4},
}
var feeBandSchema = []fieldSpec{
	{"mode", "uint32", 4},
	{"type", "uint32", 4},
	{"value", "float64", 8},
	{"field_03_Bd", "float64", 8},
	{"field_04_Cd", "float64", 8},
	{"field_05_Yl", "float64", 8},
	{"field_06_Xl", "float64", 8},
	{"currency", "utf16le", 32},
}

type wireField struct {
	Path   string `json:"path"`
	Offset int    `json:"offset"`
	Bytes  int    `json:"bytes"`
	Type   string `json:"type"`
	Value  any    `json:"value"`
	Hex    string `json:"hex"`
}

type fieldReader struct {
	body   []byte
	offset int
	fields []wireField
}

func jsonFloat(data []byte) any {
	f := moneyAt(data, 0)
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return strconv.FormatFloat(f, 'g', -1, 64)
	}
	return f
}

func (r *fieldReader) field(path string, spec fieldSpec) error {
	if len(r.body)-r.offset < spec.size {
		return fmt.Errorf("%s 在偏移 %d 处不完整", path, r.offset)
	}
	data := r.body[r.offset : r.offset+spec.size]
	var value any
	switch spec.kind {
	case "uint8":
		value = data[0]
	case "int8":
		value = int8(data[0])
	case "uint16":
		value = little.Uint16(data)
	case "uint32":
		value = little.Uint32(data)
	case "int32":
		value = int32(little.Uint32(data))
	case "uint64":
		value = strconv.FormatUint(little.Uint64(data), 10)
	case "float64":
		value = jsonFloat(data)
	case "utf16le":
		value = accountText(data)
	case "float64[]":
		values := make([]any, 0, len(data)/8)
		for i := 0; i < len(data); i += 8 {
			values = append(values, jsonFloat(data[i:]))
		}
		value = values
	case "bytes":
		value = hex.EncodeToString(data)
	default:
		return fmt.Errorf("unknown field type %q", spec.kind)
	}
	r.fields = append(r.fields, wireField{path, r.offset, spec.size, spec.kind, value, hex.EncodeToString(data)})
	r.offset += spec.size
	return nil
}

func (r *fieldReader) record(path string, specs []fieldSpec) error {
	for _, spec := range specs {
		if err := r.field(path+"."+spec.name, spec); err != nil {
			return err
		}
	}
	return nil
}

// A count precedes each collection. Rule bands follow each individual rule.
func (r *fieldReader) collection(path string, signed bool, schema, bands []fieldSpec, signedBands bool) error {
	start := r.offset
	kind := "uint32"
	if signed {
		kind = "int32"
	}
	if err := r.field(path+".count", fieldSpec{"", kind, 4}); err != nil {
		return err
	}
	n := little.Uint32(r.body[start:])
	minSize := 0
	for _, s := range schema {
		minSize += s.size
	}
	if bands != nil {
		minSize += 4
	}
	if uint64(n) > uint64(len(r.body)-r.offset)/uint64(minSize) {
		return fmt.Errorf("%s 在偏移 %d 的记录数 %d 超出回包范围", path, start, n)
	}
	for i := uint32(0); i < n; i++ {
		p := fmt.Sprintf("%s[%d]", path, i)
		if err := r.record(p, schema); err != nil {
			return err
		}
		if bands != nil {
			if err := r.collection(p+".bands", signedBands, bands, nil, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func writeAccountJSON(w io.Writer, body []byte) error {
	r := fieldReader{body: body}
	if err := r.record("account", headerSchema); err != nil {
		return err
	}
	// When the first extension word is zero, the terminal reads that same
	// word as the flags field. There is no separate override-count word.
	if len(body)-r.offset >= 4 && little.Uint32(body[r.offset:]) != 0 {
		if err := r.collection("symbol_overrides", false, symbolOverrideSchema, nil, false); err != nil {
			return err
		}
	}
	for _, spec := range []fieldSpec{{"flags", "int32", 4}, {"field_28_Hj", "int32", 4}, {"field_29", "uint64", 8}} {
		if r.offset == len(body) {
			break
		}
		if err := r.field("extensions."+spec.name, spec); err != nil {
			return err
		}
	}
	if r.offset < len(body) {
		if err := r.collection("rules", true, ruleSchema, ruleBandSchema, true); err != nil {
			return err
		}
	}
	if r.offset < len(body) {
		if err := r.collection("fee_rules", false, feeRuleSchema, feeBandSchema, false); err != nil {
			return err
		}
	}
	if r.offset < len(body) {
		if err := r.field("unknown_tail", fieldSpec{"", "bytes", len(body) - r.offset}); err != nil {
			return err
		}
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(struct {
		Command   int         `json:"cmd"`
		BodyBytes int         `json:"body_bytes"`
		ByteOrder string      `json:"byte_order"`
		Fields    []wireField `json:"fields"`
	}{cmdAccount, len(body), "little-endian", r.fields})
}

func dumpFileJSON(path string, w io.Writer) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	expected := -1
	var body []byte
	for scanner.Scan() {
		line := strings.TrimPrefix(scanner.Text(), "\ufeff")
		if expected < 0 {
			if !strings.HasPrefix(line, "cmd=3  body_bytes=") {
				continue
			}
			expected, err = strconv.Atoi(strings.TrimPrefix(line, "cmd=3  body_bytes="))
			if err != nil || expected < 0 {
				return fmt.Errorf("cmd=3 回包长度无效")
			}
			continue
		}
		if line == "" || strings.HasPrefix(line, "cmd=") {
			break
		}
		// hex.Dump pads the hex column and separates it from ASCII with '|'.
		column, _, ok := strings.Cut(line, "|")
		parts := strings.Fields(column)
		if !ok || len(parts) < 2 {
			return fmt.Errorf("十六进制行无效")
		}
		offset, err := strconv.ParseUint(parts[0], 16, 64)
		if err != nil || offset != uint64(len(body)) {
			return fmt.Errorf("十六进制偏移不连续: %s", parts[0])
		}
		for _, p := range parts[1:] {
			v, err := strconv.ParseUint(p, 16, 8)
			if err != nil || len(p) != 2 {
				return fmt.Errorf("偏移 %d 的字节无效", len(body))
			}
			body = append(body, byte(v))
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if expected < 0 {
		return fmt.Errorf("文件中未找到 cmd=3")
	}
	if expected != len(body) {
		return fmt.Errorf("cmd=3 声明 %d 字节，实际读取 %d 字节", expected, len(body))
	}
	return writeAccountJSON(w, body)
}
