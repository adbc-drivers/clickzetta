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
	"fmt"
	"strings"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

func (s *statementImpl) executeBoundQuery(ctx context.Context) (array.RecordReader, int64, error) {
	var schema *arrow.Schema
	var records []arrow.RecordBatch
	releaseRecords := func() {
		for _, record := range records {
			record.Release()
		}
	}

	err := s.forEachBinding(func(record arrow.RecordBatch, row int) error {
		query, err := bindQuery(s.query, record, row)
		if err != nil {
			return err
		}
		reader, err := queryArrowStream(ctx, s.conn.conn, query, nil)
		if err != nil {
			return adbc.Error{Code: adbc.StatusInternal, Msg: fmt.Sprintf("failed to execute bound query: %v", err)}
		}
		defer reader.Release()

		if schema == nil {
			schema = reader.Schema()
		}
		for reader.Next() {
			batch := reader.RecordBatch()
			if !schemasHaveEqualTypes(schema, batch.Schema()) {
				return adbc.Error{Code: adbc.StatusInternal, Msg: "bound query returned inconsistent result types"}
			}
			records = append(records, array.NewRecordBatch(schema, batch.Columns(), batch.NumRows()))
		}
		if err := reader.Err(); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		releaseRecords()
		return nil, -1, err
	}
	if schema == nil {
		releaseRecords()
		return nil, -1, adbc.Error{Code: adbc.StatusInvalidState, Msg: "bound query produced no result schema"}
	}

	reader, err := array.NewRecordReader(schema, records)
	releaseRecords()
	if err != nil {
		return nil, -1, adbc.Error{Code: adbc.StatusInternal, Msg: fmt.Sprintf("failed to build bound query result: %v", err)}
	}
	return newRefCountedRecordReader(reader), -1, nil
}

func schemasHaveEqualTypes(left *arrow.Schema, right *arrow.Schema) bool {
	if left.NumFields() != right.NumFields() {
		return false
	}
	for index := 0; index < left.NumFields(); index++ {
		if !arrow.TypeEqual(left.Field(index).Type, right.Field(index).Type) {
			return false
		}
	}
	return true
}

func (s *statementImpl) executeBoundUpdate(ctx context.Context) (int64, error) {
	err := s.forEachBinding(func(record arrow.RecordBatch, row int) error {
		query, err := bindQuery(s.query, record, row)
		if err != nil {
			return err
		}
		reader, err := queryArrowStream(ctx, s.conn.conn, query, nil)
		if err != nil {
			return adbc.Error{Code: adbc.StatusInternal, Msg: fmt.Sprintf("failed to execute bound update: %v", err)}
		}
		reader.Release()
		return nil
	})
	return -1, err
}

func (s *statementImpl) forEachBinding(callback func(arrow.RecordBatch, int) error) error {
	if s.bound != nil {
		for row := 0; row < int(s.bound.NumRows()); row++ {
			if err := callback(s.bound, row); err != nil {
				return err
			}
		}
		return nil
	}
	if s.boundStream == nil {
		return adbc.Error{Code: adbc.StatusInvalidState, Msg: "no bound data"}
	}
	for s.boundStream.Next() {
		record := s.boundStream.RecordBatch()
		for row := 0; row < int(record.NumRows()); row++ {
			if err := callback(record, row); err != nil {
				return err
			}
		}
	}
	if err := s.boundStream.Err(); err != nil {
		return adbc.Error{Code: adbc.StatusInternal, Msg: fmt.Sprintf("failed to read bound stream: %v", err)}
	}
	return nil
}

func bindQuery(query string, record arrow.RecordBatch, row int) (string, error) {
	var result strings.Builder
	column := 0
	state := byte(0)
	escaped := false

	for index := 0; index < len(query); index++ {
		character := query[index]
		if state != 0 {
			result.WriteByte(character)
			if escaped {
				escaped = false
				continue
			}
			if character == '\\' {
				escaped = true
				continue
			}
			if character == state {
				state = 0
			}
			continue
		}

		switch character {
		case '\'', '"', '`':
			state = character
			result.WriteByte(character)
		case '?':
			if column >= int(record.NumCols()) {
				return "", adbc.Error{Code: adbc.StatusInvalidArgument, Msg: "not enough bound values for query placeholders"}
			}
			literal, err := arrowValueSQL(record.Column(column), row)
			if err != nil {
				return "", adbc.Error{Code: adbc.StatusNotImplemented, Msg: fmt.Sprintf("cannot bind parameter %d: %v", column+1, err)}
			}
			result.WriteString(literal)
			column++
		default:
			result.WriteByte(character)
		}
	}
	if column != int(record.NumCols()) {
		return "", adbc.Error{Code: adbc.StatusInvalidArgument, Msg: "too many bound values for query placeholders"}
	}
	return result.String(), nil
}
