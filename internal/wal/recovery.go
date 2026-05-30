package wal

import (
	"bufio"
	"encoding/json"
	"os"
	"time"

	"github.com/psidh/helios/internal/cache"
)

func Recover(path string, cache cache.Cache) error {
	file, err := os.Open(path)

	if err != nil {

		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	defer file.Close()

	scanner := bufio.NewScanner(file)

	for scanner.Scan() {
		var record Record

		err := json.Unmarshal(scanner.Bytes(), &record)

		if err != nil {
			continue
		}

		switch record.Op {
		case "PUT":
			if record.ExpiresAt != 0 && time.Now().Unix() > record.ExpiresAt {
				continue
			}

			ttl := int64(0)

			if record.ExpiresAt != 0 {
				ttl = record.ExpiresAt -
					time.Now().Unix()

				if ttl < 0 {
					continue
				}
			}

			cache.Put(record.Key, record.Value, record.ExpiresAt)

		case "DELETE":
			cache.Delete(record.Key)
		}
	}

	return scanner.Err()
}
