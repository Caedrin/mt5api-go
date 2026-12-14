package mt5

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"unicode/utf16"

	"github.com/gorilla/websocket"
)

var little = binary.LittleEndian

const cmdLogout = 2

// Public Web Terminal bootstrap key. The server supplies a new key for login.
var handshakeKey = [32]byte{
	0x02, 0xde, 0x02, 0xa1, 0xa6, 0x5c, 0xc7, 0x94, 0x68, 0x4f, 0xcb, 0xea, 0x1e, 0xcb, 0x0f, 0xd7,
	0x4a, 0xe6, 0x57, 0xe4, 0x36, 0x62, 0xc1, 0x1e, 0xee, 0x88, 0x5d, 0x2f, 0xd6, 0x4f, 0x49, 0x64,
}

func loginPayload(account uint64, password string, meta loginMetadata, previousID uint64) ([]byte, error) {
	payload := make([]byte, 912)
	if pass := utf16.Encode([]rune(password)); len(pass) == 320 {
		if _, err := hex.Decode(payload[744:904], []byte(password)); err != nil {
			return nil, fmt.Errorf("无效的已保存密码: %w", err)
		}
	} else {
		putLoginText(payload[4:68], password)
	}
	putLoginText(payload[68:196], meta.otp)
	copy(payload[196:212], meta.fingerprint[:])
	putLoginText(payload[212:276], meta.utmCampaign)
	putLoginText(payload[276:340], meta.utmSource)
	little.PutUint32(payload[476:], putLoginText(payload[480:736], meta.referrerHost))
	little.PutUint64(payload[736:], account)
	little.PutUint64(payload[904:], previousID)
	return payload, nil
}

func accessServerLoginPayload(account uint64, password, server string) []byte {
	payload := make([]byte, 912)
	putLoginText(payload[4:476], password)
	little.PutUint32(payload[476:480], putLoginText(payload[480:736], server))
	little.PutUint64(payload[736:744], account)
	return payload
}

func putLoginText(dst []byte, value string) uint32 {
	units := utf16.Encode([]rune(value))
	units = units[:min(len(units), len(dst)/2)]
	for i, unit := range units {
		little.PutUint16(dst[2*i:], unit)
	}
	return uint32(len(units))
}

func writeCommand(conn *websocket.Conn, block cipher.Block, command uint16, payload []byte) error {
	frame, err := commandFrame(block, command, payload)
	if err != nil {
		return err
	}
	return conn.WriteMessage(websocket.BinaryMessage, frame)
}

func commandFrame(block cipher.Block, command uint16, payload []byte) ([]byte, error) {
	request := make([]byte, 4+len(payload))
	if _, err := rand.Read(request[:2]); err != nil {
		return nil, err
	}
	little.PutUint16(request[2:], command)
	copy(request[4:], payload)
	return encodeFrame(block, request), nil
}

func readReply(conn *websocket.Conn, block cipher.Block) ([]byte, error) {
	kind, frame, err := conn.ReadMessage()
	if err != nil {
		return nil, err
	}
	return decodeReply(block, kind, frame)
}

func decodeReply(block cipher.Block, kind int, frame []byte) ([]byte, error) {
	if kind != websocket.BinaryMessage {
		return nil, errors.New("预期收到 WebSocket 二进制消息")
	}
	reply, err := decodeFrame(block, frame)
	if err == nil && len(reply) < 5 {
		return nil, errors.New("响应头不完整")
	}
	return reply, err
}

func exchange(conn *websocket.Conn, key []byte, command uint16, payload []byte) ([]byte, error) {
	return exchangeWithPush(conn, key, command, payload, nil)
}

func exchangeWithPush(conn *websocket.Conn, key []byte, command uint16, payload []byte, onPush func(uint16, []byte) error) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	if err := writeCommand(conn, block, command, payload); err != nil {
		return nil, err
	}
	for {
		reply, err := readReply(conn, block)
		if err != nil {
			return nil, err
		}
		if got := little.Uint16(reply[2:]); got != command {
			if got == cmdHeartbeat && reply[4] == 0 {
				continue
			}
			if onPush != nil {
				if err := onPush(got, reply[5:]); err != nil {
					return nil, err
				}
				continue
			}
			// Once logged in, notifications can arrive before the requested
			// account snapshot. Only one request is in flight on this session.
			if command == cmdAccount || command == cmdPositions || command == cmdHistory || command == cmdSymbolDirectory || command == cmdSymbolSpec {
				continue
			}
			return nil, fmt.Errorf("预期命令 %d，收到 %d", command, got)
		}
		if reply[4] != 0 {
			if command == 28 {
				return nil, fmt.Errorf("%w: 命令 %d 被服务器拒绝，返回码 %d", ErrLoginRejected, command, reply[4])
			}
			return nil, fmt.Errorf("命令 %d 被服务器拒绝，返回码 %d", command, reply[4])
		}
		return reply[5:], nil
	}
}

func encodeFrame(block cipher.Block, message []byte) []byte {
	padding := aes.BlockSize - len(message)%aes.BlockSize
	size := len(message) + padding
	frame := make([]byte, 8+size)
	little.PutUint32(frame, uint32(size))
	little.PutUint32(frame[4:], 1)
	data := frame[8:]
	copy(data, message)
	copy(data[len(message):], bytes.Repeat([]byte{byte(padding)}, padding))
	cipher.NewCBCEncrypter(block, make([]byte, aes.BlockSize)).CryptBlocks(data, data)
	return frame
}

func decodeFrame(block cipher.Block, frame []byte) ([]byte, error) {
	if len(frame) < 8 {
		return nil, errors.New("MT5 消息头不完整")
	}
	// Real41 sends 0 in replies; the client sends 1 in requests.
	flags := little.Uint32(frame[4:])
	if flags > 1 || int64(little.Uint32(frame)) != int64(len(frame)-8) {
		return nil, fmt.Errorf("MT5 消息头字段不匹配 (length=%d, flags=%#x, ciphertext=%d)", little.Uint32(frame), flags, len(frame)-8)
	}
	data := frame[8:]
	if len(data) == 0 || len(data)%aes.BlockSize != 0 {
		return nil, errors.New("MT5 密文长度不正确")
	}
	cipher.NewCBCDecrypter(block, make([]byte, aes.BlockSize)).CryptBlocks(data, data)
	padding := int(data[len(data)-1])
	if padding < 1 || padding > aes.BlockSize || !bytes.Equal(data[len(data)-padding:], bytes.Repeat([]byte{byte(padding)}, padding)) {
		return nil, errors.New("MT5 消息填充不正确")
	}
	return data[:len(data)-padding], nil
}
