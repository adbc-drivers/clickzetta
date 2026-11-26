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
		query, err := bindQuery(s.query, record, row, s.conn.escapeMode)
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
	for index := range left.NumFields() {
		if !arrow.TypeEqual(left.Field(index).Type, right.Field(index).Type) {
			return false
		}
	}
	return true
}

func (s *statementImpl) executeBoundUpdate(ctx context.Context) (int64, error) {
	err := s.forEachBinding(func(record arrow.RecordBatch, row int) error {
		query, err := bindQuery(s.query, record, row, s.conn.escapeMode)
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
		for row := range int(s.bound.NumRows()) {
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
		for row := range int(record.NumRows()) {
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

// scanPlaceholders walks a query and calls onPlaceholder for every '?' that is
// really a parameter marker, passing the index of the '?' and the index just
// past it. Question marks inside string/identifier literals or comments are
// skipped so they never consume a bound value. Under escapeQuote a backslash
// is an ordinary character, so it cannot hide a closing quote.
func scanPlaceholders(query string, mode escapeMode, onPlaceholder func(index, next int) error) error {
	quote := byte(0)
	escaped := false
	lineComment := false
	blockComment := false

	for index := 0; index < len(query); index++ {
		character := query[index]
		if lineComment {
			if character == '\n' {
				lineComment = false
			}
			continue
		}
		if blockComment {
			if character == '*' && index+1 < len(query) && query[index+1] == '/' {
				index++
				blockComment = false
			}
			continue
		}
		if quote != 0 {
			if escaped {
				escaped = false
				continue
			}
			if character == '\\' && mode != escapeQuote {
				escaped = true
				continue
			}
			if character == quote {
				if index+1 < len(query) && query[index+1] == quote {
					index++
					continue
				}
				quote = 0
			}
			continue
		}

		switch character {
		case '\'', '"', '`':
			quote = character
		case '-':
			if index+1 < len(query) && query[index+1] == '-' {
				index++
				lineComment = true
			}
		case '/':
			if index+1 < len(query) && query[index+1] == '*' {
				index++
				blockComment = true
			}
		case '?':
			if err := onPlaceholder(index, index+1); err != nil {
				return err
			}
		}
	}
	return nil
}

func countPlaceholders(query string, mode escapeMode) int {
	count := 0
	_ = scanPlaceholders(query, mode, func(_, _ int) error {
		count++
		return nil
	})
	return count
}

// releaseConsumedStream drops a bound stream once it has been read to the end.
// Unlike a bound RecordBatch it cannot be replayed, so keeping it would make a
// second execute silently produce nothing.
func (s *statementImpl) releaseConsumedStream() {
	if s.boundStream != nil {
		s.boundStream.Release()
		s.boundStream = nil
	}
}

// requireBinding rejects an unbound execute whose query still has parameter
// markers, instead of sending the raw '?' to the server.
func (s *statementImpl) requireBinding() error {
	if s.bound != nil || s.boundStream != nil {
		return nil
	}
	if countPlaceholders(s.query, s.conn.escapeMode) == 0 {
		return nil
	}
	return adbc.Error{Code: adbc.StatusInvalidState, Msg: "query has parameter placeholders but no data is bound"}
}

func bindQuery(query string, record arrow.RecordBatch, row int, mode escapeMode) (string, error) {
	var result strings.Builder
	var bindErr error
	last := 0
	column := 0

	_ = scanPlaceholders(query, mode, func(index, next int) error {
		if column >= int(record.NumCols()) {
			bindErr = adbc.Error{Code: adbc.StatusInvalidArgument, Msg: "not enough bound values for query placeholders"}
			return bindErr
		}
		literal, err := arrowValueSQL(record.Column(column), row, mode)
		if err != nil {
			bindErr = adbc.Error{Code: adbc.StatusNotImplemented, Msg: fmt.Sprintf("cannot bind parameter %d: %v", column+1, err)}
			return bindErr
		}
		result.WriteString(query[last:index])
		result.WriteString(literal)
		last = next
		column++
		return nil
	})
	if bindErr != nil {
		return "", bindErr
	}
	if column != int(record.NumCols()) {
		return "", adbc.Error{Code: adbc.StatusInvalidArgument, Msg: "too many bound values for query placeholders"}
	}
	result.WriteString(query[last:])
	return result.String(), nil
}
