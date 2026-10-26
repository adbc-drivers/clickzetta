// Copyright (c) 2025 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clickzetta

import (
	"context"
	"database/sql/driver"
	"fmt"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/clickzetta/goclickzetta"
)

func queryArrowStream(ctx context.Context, conn *goclickzetta.ClickzettaConn, query string, args []driver.NamedValue) (reader array.RecordReader, err error) {
	return queryArrowStreamOnce(ctx, conn, query, args)
}

func queryArrowStreamRetryDuplicate(ctx context.Context, conn *goclickzetta.ClickzettaConn, query string, args []driver.NamedValue) (reader array.RecordReader, err error) {
	for attempt := 0; attempt < 4; attempt++ {
		reader, err = queryArrowStreamOnce(ctx, conn, query, args)
		if err == nil || !isDuplicateJobError(err) {
			return reader, err
		}
		if reader != nil {
			reader.Release()
			reader = nil
		}

		delay := time.Duration(attempt+1) * 25 * time.Millisecond
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
	}
	return reader, err
}

func queryArrowStreamOnce(ctx context.Context, conn *goclickzetta.ClickzettaConn, query string, args []driver.NamedValue) (reader array.RecordReader, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			reader = nil
			err = fmt.Errorf("ClickZetta SDK panicked while executing query: %v", recovered)
		}
	}()

	return conn.QueryArrowStream(ctx, query, args)
}

func isDuplicateJobError(err error) bool {
	message := err.Error()
	return strings.Contains(message, "CZLH-60007") || strings.Contains(message, "Job already submitted")
}

// isMissingTableError reports whether the server rejected a statement because
// the target table does not exist (CZLH-42000 "table or view not found").
func isMissingTableError(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "table or view not found") || strings.Contains(message, "table not found")
}
