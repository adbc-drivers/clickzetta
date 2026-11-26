// Copyright (c) 2025 ADBC Drivers Contributors
//
// This file has been modified from its original version, which is
// under the Apache License:
//
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package clickzetta

import (
	"context"
	"fmt"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

type statementImpl struct {
	driverbase.StatementImplBase
	conn          *connectionImpl
	query         string
	bound         arrow.RecordBatch
	boundStream   array.RecordReader
	ingestOptions driverbase.BulkIngestOptions
}

func (s *statementImpl) Base() *driverbase.StatementImplBase {
	return &s.StatementImplBase
}

func (s *statementImpl) Close(ctx context.Context) error {
	if s.conn == nil {
		return adbc.Error{
			Msg:  "statement already closed",
			Code: adbc.StatusInvalidState,
		}
	}
	s.releaseBinding()
	s.conn = nil
	return nil
}

func (s *statementImpl) SetOption(ctx context.Context, key, val string) error {
	handled, err := s.ingestOptions.SetOption(&s.ErrorHelper, key, val)
	if handled {
		if err == nil && key == adbc.OptionKeyIngestTargetTable && val != "" {
			s.query = ""
		}
		return err
	}
	if err := s.StatementImplBase.SetOption(ctx, key, val); err == nil {
		return nil
	}
	return adbc.Error{
		Code: adbc.StatusNotImplemented,
		Msg:  fmt.Sprintf("unsupported statement option: %s", key),
	}
}

// Unknown statement options must report NotFound so callers can tell them
// apart from options that exist but are not supported; the embedded base
// reports NotImplemented for every key it does not handle itself.
func unknownStatementOption(key string) error {
	return adbc.Error{Code: adbc.StatusNotFound, Msg: fmt.Sprintf("unknown statement option: %s", key)}
}

func (s *statementImpl) GetOption(ctx context.Context, key string) (string, error) {
	value, err := s.StatementImplBase.GetOption(ctx, key)
	if err != nil {
		return "", unknownStatementOption(key)
	}
	return value, nil
}

func (s *statementImpl) GetOptionBytes(ctx context.Context, key string) ([]byte, error) {
	value, err := s.StatementImplBase.GetOptionBytes(ctx, key)
	if err != nil {
		return nil, unknownStatementOption(key)
	}
	return value, nil
}

func (s *statementImpl) GetOptionInt(ctx context.Context, key string) (int64, error) {
	value, err := s.StatementImplBase.GetOptionInt(ctx, key)
	if err != nil {
		return 0, unknownStatementOption(key)
	}
	return value, nil
}

func (s *statementImpl) GetOptionDouble(ctx context.Context, key string) (float64, error) {
	value, err := s.StatementImplBase.GetOptionDouble(ctx, key)
	if err != nil {
		return 0, unknownStatementOption(key)
	}
	return value, nil
}

func (s *statementImpl) SetSqlQuery(ctx context.Context, query string) error {
	s.ingestOptions.Clear()
	s.releaseBinding()
	s.query = query
	return nil
}

func (s *statementImpl) Prepare(ctx context.Context) error {
	if s.query == "" {
		return adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  "no query set",
		}
	}

	if s.conn == nil || s.conn.conn == nil {
		return adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  "connection is nil",
		}
	}

	return nil
}

func (s *statementImpl) ExecuteQuery(ctx context.Context) (array.RecordReader, int64, error) {
	if s.conn == nil || s.conn.conn == nil {
		return nil, -1, adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  "connection is nil",
		}
	}
	if s.ingestOptions.IsSet() {
		rows, err := s.executeIngest(ctx)
		if err != nil {
			return nil, rows, err
		}
		reader, err := array.NewRecordReader(arrow.NewSchema(nil, nil), nil)
		if err != nil {
			return nil, rows, adbc.Error{Code: adbc.StatusInternal, Msg: fmt.Sprintf("failed to create empty ingestion result: %v", err)}
		}
		return newRefCountedRecordReader(reader), rows, nil
	}
	if s.query == "" {
		return nil, -1, adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  "no query set",
		}
	}
	if err := s.requireBinding(); err != nil {
		return nil, -1, err
	}
	if s.bound != nil || s.boundStream != nil {
		defer s.releaseConsumedStream()
		return s.executeBoundQuery(ctx)
	}

	// Execute query and get rows (returns arrow RecordReader)
	reader, err := queryArrowStream(ctx, s.conn.conn, s.query, nil)
	if err != nil {
		return nil, -1, adbc.Error{
			Code: adbc.StatusInternal,
			Msg:  fmt.Sprintf("failed to execute query: %v", err),
		}
	}
	return newRefCountedRecordReader(reader), -1, nil
}

func (s *statementImpl) ExecuteUpdate(ctx context.Context) (int64, error) {
	if s.conn == nil || s.conn.conn == nil {
		return -1, adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  "connection is nil",
		}
	}

	if s.ingestOptions.IsSet() {
		return s.executeIngest(ctx)
	}

	if s.query == "" {
		return -1, adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  "no query set",
		}
	}
	if err := s.requireBinding(); err != nil {
		return -1, err
	}
	if s.bound != nil || s.boundStream != nil {
		defer s.releaseConsumedStream()
		return s.executeBoundUpdate(ctx)
	}

	reader, err := queryArrowStream(ctx, s.conn.conn, s.query, nil)
	if err != nil {
		return -1, adbc.Error{
			Code: adbc.StatusInternal,
			Msg:  fmt.Sprintf("failed to execute update: %v", err),
		}
	}
	reader.Release()

	return -1, nil
}

func (s *statementImpl) Bind(ctx context.Context, values arrow.RecordBatch) error {
	s.releaseBinding()
	s.bound = values
	if s.bound != nil {
		s.bound.Retain()
	}
	return nil
}

func (s *statementImpl) BindStream(ctx context.Context, stream array.RecordReader) error {
	s.releaseBinding()
	s.boundStream = stream
	if s.boundStream != nil {
		s.boundStream.Retain()
	}
	return nil
}

func (s *statementImpl) releaseBinding() {
	if s.bound != nil {
		s.bound.Release()
		s.bound = nil
	}
	if s.boundStream != nil {
		s.boundStream.Release()
		s.boundStream = nil
	}
}

func (s *statementImpl) GetParameterSchema(ctx context.Context) (*arrow.Schema, error) {
	// This would require parsing the SQL query to determine parameter types
	// For now, return nil to indicate unknown schema
	return nil, adbc.Error{
		Code: adbc.StatusNotImplemented,
		Msg:  "parameter schema detection not implemented",
	}
}

func (s *statementImpl) SetSubstraitPlan(ctx context.Context, plan []byte) error {
	// ClickZetta doesn't support Substrait plans
	return adbc.Error{
		Code: adbc.StatusNotImplemented,
		Msg:  "Substrait plans not supported",
	}
}

func (s *statementImpl) ExecutePartitions(ctx context.Context) (*arrow.Schema, adbc.Partitions, int64, error) {
	// ClickZetta doesn't support partitioned result sets
	return nil, adbc.Partitions{}, -1, adbc.Error{
		Code: adbc.StatusNotImplemented,
		Msg:  "partitioned result sets not supported",
	}
}
