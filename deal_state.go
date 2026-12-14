package mt5

import (
	"crypto/sha256"
	"encoding/binary"

	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	bolt "go.etcd.io/bbolt"
)

var dealMeta = []byte("progress-v1")
var printedDeals = []byte("printed-tickets")

type dealState struct {
	db      *bolt.DB
	deliver func(Deal) error
}

func dealStatePath(dir, server string, login uint64) (string, error) {
	if dir == "" {
		root, err := os.UserConfigDir()
		if err != nil {
			return "", err
		}
		dir = filepath.Join(root, "mt5login", "deals")
	}
	identity := sha256.Sum256([]byte(fmt.Sprintf("%s/%d", strings.ToLower(strings.TrimSpace(server)), login)))
	return filepath.Join(dir, fmt.Sprintf("%x.db", identity[:16])), nil
}

func openDealState(path string, deliver func(Deal) error, started time.Time) (*dealState, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	// bbolt owns an OS file lock until Close, including between reconnects.
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, fmt.Errorf("打开成交进度 %s: %w", path, err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		meta, err := tx.CreateBucketIfNotExists(dealMeta)
		if err != nil {
			return err
		}
		if _, err = tx.CreateBucketIfNotExists(printedDeals); err != nil {
			return err
		}
		if meta.Get([]byte("started_utc_ms")) == nil {
			return meta.Put([]byte("started_utc_ms"), binary.BigEndian.AppendUint64(nil, uint64(started.UnixMilli())))
		}
		return nil
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return &dealState{db: db, deliver: deliver}, nil
}

// Both history requests and deal timestamps use the broker's calendar clock.
// Freeze the first-start boundary; a later change of UTC offset must not
// reinterpret when this listener started.
func (s *dealState) bounds(offset int64) (startMS, through int64, err error) {
	err = s.db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(dealMeta)
		read := func(key string) (int64, error) {
			data := meta.Get([]byte(key))
			if len(data) != 8 {
				return 0, fmt.Errorf("成交进度字段 %s 无效", key)
			}
			return int64(binary.BigEndian.Uint64(data)), nil
		}
		if meta.Get([]byte("start_server_ms")) == nil {
			start, err := read("started_utc_ms")
			if err != nil {
				return err
			}
			startMS = start + offset*1000
			if err := meta.Put([]byte("start_server_ms"), binary.BigEndian.AppendUint64(nil, uint64(startMS))); err != nil {
				return err
			}
		} else {
			var err error
			startMS, err = read("start_server_ms")
			if err != nil {
				return err
			}
		}
		through = startMS / 1000
		if meta.Get([]byte("through")) != nil {
			var err error
			through, err = read("through")
			return err
		}
		return nil
	})
	return
}

func (s *dealState) advance(through int64) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(dealMeta).Put([]byte("through"), binary.BigEndian.AppendUint64(nil, uint64(through)))
	})
}

func (s *dealState) emit(d accountDeal) error {
	key := binary.BigEndian.AppendUint64(nil, d.Ticket)
	var seen bool
	if err := s.db.View(func(tx *bolt.Tx) error { seen = tx.Bucket(printedDeals).Get(key) != nil; return nil }); err != nil {
		return err
	}
	if seen {
		return nil
	}
	if err := s.deliver(d); err != nil {
		return err
	}
	// The consumer and checkpoint store do not share a transaction. Mark after a
	// successful write so recovery favors a possible duplicate over a lost fill.
	return s.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(printedDeals).Put(key, []byte{1}) })
}
